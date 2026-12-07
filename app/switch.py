"""本地 UDP 转发器：模拟交换机按出口转发组播业务。

模型：
- 同一组播地址（group）上挂若干监看终端，终端按“出口”分组；
  一个出口下可有多台终端（共享同一物理口，类似 hub 级联）。
- 每台终端一份订阅：mode=include（只收名单内）或 exclude（只收名单外）+ 源地址名单。
- 终端周期续报（UDP report 到控制口）保持订阅有效；续报超时只撤掉该终端的订阅，
  名单配置保留，恢复续报即重新生效。
- 数据包从两个模拟接入口之一进入；每包按收包时刻的完整订阅状态决策：
  某出口下任一有效订阅接受该源，该出口即转发一份（一份，不是每个订阅一份）。
- 共享判定缓存：两个接入口对同一 (源, 出口) 共用一份“转发/拒转”结论，
  命中即省去逐终端查表；缓存为固定容量 LRU（decision_cache_capacity 条），
  额外空间只受该固定容量约束，与配置规模无关。名单整份替换、续报使订阅生效、
  超时清扫撤订等状态变化按受影响范围使对应条目失效，之后到达的包按新状态重判；
  被拒的名单修改、只延长有效期的续报不动缓存，已有判定继续复用。
"""
import ipaddress
import json
import socket
import threading
import time
from collections import OrderedDict, deque

DEFAULT_GROUP = "239.10.10.10"
MAX_LIST = 128  # 名单最大条数
# 共享判定缓存的固定容量上限（条目数），防止连续试发任意源时缓存无限增长。
# 缓存按 (源, 出口) 记录“转发/拒转”结论，两个接入口共用同一份判定。
DEFAULT_DECISION_CACHE = 1024


def _now():
    return time.time()


class Switch:
    def __init__(self, group=DEFAULT_GROUP, sub_timeout=6.0,
                 control_addr=("127.0.0.1", 9000), log_len=200,
                 decision_cache_capacity=DEFAULT_DECISION_CACHE):
        self.group = group
        self.sub_timeout = float(sub_timeout)
        self.control_addr = tuple(control_addr)
        self.lock = threading.RLock()
        # 终端订阅：port / mode / sources / last_report / active / reporting
        self.terminals = {}
        # 出口：addr / terminals[] / rx 日志 / 计数
        self.ports = {}
        # 接入口：addr / rx / ignored
        self.ingress = {}
        # 共享判定缓存（两个接入口共用）：(源, 出口) -> 是否转发；固定容量 LRU。
        # 另按出口累计命中次数（转发命中与拒转命中都计入），清空统计时一并归零。
        self.decision_cache_capacity = max(1, int(decision_cache_capacity))
        self._decision_cache = OrderedDict()
        self.events = deque(maxlen=log_len)
        self.log_len = log_len
        self._send_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._socks = []
        self._threads = []
        self._stop = threading.Event()

    # ---------------- 拓扑 ----------------
    def add_ingress(self, name, addr):
        with self.lock:
            self.ingress[name] = {"addr": tuple(addr), "rx": 0, "ignored": 0}

    def add_port(self, name, addr, terminals):
        with self.lock:
            self.ports[name] = {
                "addr": tuple(addr), "terminals": list(terminals),
                "rx": deque(maxlen=self.log_len), "rx_count": 0, "tx_count": 0,
                "term_rx": {t: 0 for t in terminals},
                "cache_hits": 0,  # 复用共享判定、省去逐终端查表的包数（含拒转）
            }

    def add_terminal(self, name, port):
        with self.lock:
            self.terminals[name] = {
                "port": port, "mode": "include", "sources": set(),
                "last_report": None, "active": False, "reporting": True,
            }

    # ---------------- 事件 ----------------
    def _event(self, kind, text):
        self.events.appendleft({"ts": _now(), "kind": kind, "text": text})

    # ---------------- 共享判定缓存的失效（须在 self.lock 内调用） ----------------
    def _invalidate_port_decisions(self, pname):
        """整口失效：该出口对所有源的判定重判（模式变更、撤订等）。"""
        dead = [k for k in self._decision_cache if k[1] == pname]
        for k in dead:
            del self._decision_cache[k]

    def _invalidate_sources(self, pname, sources):
        """只失效该出口下指定源的条目；其他源的判定继续复用。"""
        if not sources:
            return
        for src in sources:
            self._decision_cache.pop((src, pname), None)

    # ---------------- 名单：整份生效，失败沿用原名单 ----------------
    def set_filter(self, term, mode, sources):
        if term not in self.terminals:
            return False, f"未知终端 {term}"
        if mode not in ("include", "exclude"):
            self._event("filter_err", f"{term} 名单被拒：非法模式 {mode!r}")
            return False, f"非法模式 {mode!r}（应为 include/exclude）"
        if not isinstance(sources, (list, tuple, set, frozenset)):
            self._event("filter_err", f"{term} 名单被拒：不是地址数组")
            return False, "名单必须是地址数组"
        if len(sources) > MAX_LIST:
            self._event("filter_err", f"{term} 名单被拒：超过 {MAX_LIST} 条")
            return False, f"名单过长（>{MAX_LIST} 条）"
        clean = []
        for raw in sources:
            s = str(raw).strip()
            if not s:
                continue
            try:
                ip = ipaddress.IPv4Address(s)  # 只接受 IPv4
            except Exception:
                self._event("filter_err", f"{term} 名单被拒：非法 IPv4 地址 {s!r}，沿用原名单")
                return False, f"非法 IPv4 地址：{s!r}，整份未生效，沿用原名单"
            clean.append(str(ip))
        newset = frozenset(clean)  # 去重后整份替换
        with self.lock:
            sub = self.terminals[term]
            pname = sub["port"]
            old_mode = sub["mode"]
            old_sources = sub["sources"]
            # 精确失效，尽量保留可复用的判定：
            # - 模式变更：该终端对所有源的接受结论都可能翻转，整口失效；
            # - 仅名单增删地址：只有涉及地址的条目结论可能变化，其他源（含另一
            #   出口的全部条目）的判定原样保留。
            if mode != old_mode:
                self._invalidate_port_decisions(pname)
            else:
                self._invalidate_sources(pname, newset | old_sources)
            sub["mode"] = mode
            sub["sources"] = newset
        self._event("filter", f"{term} 名单整份生效：{mode}，{len(newset)} 条")
        return True, f"{term} 名单已整份生效（{mode}，{len(newset)} 条）"

    # ---------------- 续报 ----------------
    def set_reporting(self, term, enabled):
        with self.lock:
            if term not in self.terminals:
                return False, f"未知终端 {term}"
            self.terminals[term]["reporting"] = bool(enabled)
        self._event("report", f"{term} 续报{'恢复' if enabled else '停止'}")
        return True, "ok"

    def handle_report(self, term):
        with self.lock:
            sub = self.terminals.get(term)
            if sub is None:
                return
            sub["last_report"] = _now()
            if not sub["active"]:
                sub["active"] = True
                # 订阅由无效变有效：该出口的拒转结论可能翻转为转发，整口重判。
                self._invalidate_port_decisions(sub["port"])
                self._event("sub", f"{term} 订阅生效（续报到达）")
            # 已生效后的续报只是延长有效期，订阅状态未变：缓存原样保留。

    # ---------------- 转发决策：收包时刻的完整订阅状态 ----------------
    @staticmethod
    def _accepts(sub, src):
        in_list = src in sub["sources"]
        return in_list if sub["mode"] == "include" else not in_list

    def _decide_port(self, pname, port, src):
        """对一个出口做完整订阅判定：任一有效订阅接受该源即转发一份。

        两个接入口共用本判定缓存（键为 (源, 出口)，与接入口无关）：命中则直接
        复用既有“转发/拒转”结论，不再逐终端查表；未命中才遍历该出口终端名单，
        结论写入固定容量 LRU。整个过程在同一把锁内，两个出口对同一包依据的是
        收包时同一份完整订阅状态。
        """
        key = (src, pname)
        cached = self._decision_cache.pop(key, None)
        if cached is not None:
            self._decision_cache[key] = cached  # 标记为最近使用（LRU）
            port["cache_hits"] += 1
            return cached
        accept = False
        for t in port["terminals"]:
            sub = self.terminals[t]
            if sub["active"] and self._accepts(sub, src):
                accept = True
                break
        cache = self._decision_cache
        cache[key] = accept
        cache.move_to_end(key)
        while len(cache) > self.decision_cache_capacity:  # 固定容量约束
            cache.popitem(last=False)
        return accept

    def handle_data(self, ingress_name, msg):
        src = msg.get("src")
        group = msg.get("group")
        with self.lock:
            ing = self.ingress.get(ingress_name)
            if ing is not None:
                ing["rx"] += 1
            try:
                src = str(ipaddress.IPv4Address(str(src)))
            except Exception:
                if ing is not None:
                    ing["ignored"] += 1
                return
            if group != self.group:
                if ing is not None:
                    ing["ignored"] += 1
                return
            # 收包时刻快照（同锁内完成两个出口的判定）：任一有效订阅接受该源
            # → 该出口转发一份。两个接入口共用各出口的缓存判定，拒转同样复用。
            targets = [pname for pname, port in self.ports.items()
                       if self._decide_port(pname, port, src)]
            for pname in targets:
                self.ports[pname]["tx_count"] += 1
        out = dict(msg)
        out["src"] = src
        out["ingress"] = ingress_name
        out["fwd_ts"] = _now()
        data = json.dumps(out).encode()
        for pname in targets:
            try:
                self._send_sock.sendto(data, self.ports[pname]["addr"])
            except OSError:
                pass

    # ---------------- 出口实收记录 ----------------
    def _port_rx_loop(self, pname, sock):
        while not self._stop.is_set():
            try:
                data, _ = sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                msg = json.loads(data.decode())
            except Exception:
                continue
            with self.lock:
                port = self.ports[pname]
                port["rx_count"] += 1
                for t in port["terminals"]:  # 同口各终端共享该份拷贝
                    port["term_rx"][t] += 1
                port["rx"].appendleft({
                    "ts": _now(), "src": msg.get("src"),
                    "seq": msg.get("seq"), "ingress": msg.get("ingress"),
                })

    # ---------------- 控制口 / 接入口 ----------------
    def _control_loop(self, sock):
        while not self._stop.is_set():
            try:
                data, _ = sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                msg = json.loads(data.decode())
            except Exception:
                continue
            if msg.get("type") == "report":
                self.handle_report(str(msg.get("terminal")))

    def _ingress_loop(self, name, sock):
        while not self._stop.is_set():
            try:
                data, _ = sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                msg = json.loads(data.decode())
            except Exception:
                with self.lock:
                    self.ingress[name]["ignored"] += 1
                continue
            self.handle_data(name, msg)

    # ---------------- 续报超时清扫：只撤掉该终端的订阅 ----------------
    def _sweep_loop(self):
        while not self._stop.wait(max(0.05, self.sub_timeout / 4.0)):
            now = _now()
            with self.lock:
                for name, sub in self.terminals.items():
                    lr = sub["last_report"]
                    if sub["active"] and lr is not None and now - lr > self.sub_timeout:
                        sub["active"] = False
                        # 撤订后该出口的转发结论可能翻转为拒转，整口重判。
                        self._invalidate_port_decisions(sub["port"])
                        self._event("sub", f"{name} 续报超时，订阅已撤掉"
                                           f"（名单保留，恢复续报即重新生效）")

    # ---------------- 生命周期 ----------------
    def _spawn(self, fn, *args):
        t = threading.Thread(target=fn, args=args, daemon=True, name=fn.__name__)
        t.start()
        self._threads.append(t)

    @staticmethod
    def _bind(addr):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(tuple(addr))
        s.settimeout(0.5)
        return s

    def start(self):
        csock = self._bind(self.control_addr)
        self._socks.append(csock)
        self._spawn(self._control_loop, csock)
        for name, ing in self.ingress.items():
            s = self._bind(ing["addr"])
            self._socks.append(s)
            self._spawn(self._ingress_loop, name, s)
        for pname, port in self.ports.items():
            s = self._bind(port["addr"])
            self._socks.append(s)
            self._spawn(self._port_rx_loop, pname, s)
        self._spawn(self._sweep_loop)

    def stop(self):
        self._stop.set()
        for s in self._socks:
            try:
                s.close()
            except OSError:
                pass
        for t in self._threads:
            t.join(timeout=1.0)

    # ---------------- 状态快照 ----------------
    def reset(self):
        with self.lock:
            for p in self.ports.values():
                p["rx"].clear()
                p["rx_count"] = 0
                p["tx_count"] = 0
                p["cache_hits"] = 0  # 省去逐终端查表的包数一并归零
                for t in p["term_rx"]:
                    p["term_rx"][t] = 0
            for i in self.ingress.values():
                i["rx"] = 0
                i["ignored"] = 0
            self.events.clear()
            # 判定缓存保留：清空的是统计，订阅与名单未变，已有判定仍可复用。

    def state(self):
        with self.lock:
            now = _now()
            terms = {}
            for name, sub in self.terminals.items():
                lr = sub["last_report"]
                terms[name] = {
                    "port": sub["port"], "mode": sub["mode"],
                    "sources": sorted(sub["sources"],
                                      key=lambda s: tuple(int(x) for x in s.split("."))),
                    "active": sub["active"], "reporting": sub["reporting"],
                    "last_report_ago": None if lr is None else round(now - lr, 2),
                }
            ports = {}
            for pname, p in self.ports.items():
                ports[pname] = {
                    "terminals": list(p["terminals"]),
                    "rx_count": p["rx_count"], "tx_count": p["tx_count"],
                    "cache_hits": p["cache_hits"],
                    "term_rx": dict(p["term_rx"]),
                    "rx": list(p["rx"])[:50],
                }
            ingress = {n: {"rx": i["rx"], "ignored": i["ignored"]}
                       for n, i in self.ingress.items()}
            return {
                "group": self.group, "sub_timeout": self.sub_timeout,
                "terminals": terms, "ports": ports, "ingress": ingress,
                "decision_cache": {
                    "size": len(self._decision_cache),
                    "capacity": self.decision_cache_capacity,
                },
                "events": list(self.events)[:80], "now": now,
            }
