"""自测：同口订阅交叠、续报超时、名单整份生效、任意源地址试发、Flask API。

运行：python3 tests/selftest.py
（核心用例不依赖 Flask；若环境装有 Flask 会顺带跑 API 用例）
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.senders import SenderManager      # noqa: E402
from app.switch import Switch              # noqa: E402
from app.terminals import TerminalAgents   # noqa: E402

BASE = "127.0.0.1"
CONTROL = (BASE, 19100)
ING_A = (BASE, 19111)
ING_B = (BASE, 19112)
P1 = (BASE, 19121)
P2 = (BASE, 19122)

REPORT_INTERVAL = 0.2
SUB_TIMEOUT = 0.7

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail else ""))


def wait_until(fn, timeout=4.0, step=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if fn():
            return True
        time.sleep(step)
    return False


def rx_count(sw, port):
    with sw.lock:
        return sw.ports[port]["rx_count"]


def term_active(sw, t):
    with sw.lock:
        return sw.terminals[t]["active"]


def term_sources(sw, t):
    with sw.lock:
        return set(sw.terminals[t]["sources"])


def main():
    sw = Switch(sub_timeout=SUB_TIMEOUT, control_addr=CONTROL)
    sw.add_ingress("A", ING_A)
    sw.add_ingress("B", ING_B)
    sw.add_port("P1", P1, ["T1", "T2", "T3"])
    sw.add_port("P2", P2, ["T4"])
    for t, p in [("T1", "P1"), ("T2", "P1"), ("T3", "P1"), ("T4", "P2")]:
        sw.add_terminal(t, p)
    sw.start()
    agents = TerminalAgents(sw, report_interval=REPORT_INTERVAL)
    agents.start()
    senders = SenderManager(sw)

    try:
        # 全部终端续报起来
        ok = wait_until(lambda: all(term_active(sw, t) for t in ("T1", "T2", "T3", "T4")))
        check("全部终端续报后订阅生效", ok)

        # ---------- 用例1：同口订阅交叠，端口只转一份 ----------
        sw.set_filter("T1", "include", ["10.0.0.8"])
        sw.set_filter("T2", "exclude", [])          # 收全部
        sw.set_filter("T3", "include", ["10.0.0.9"])
        sw.set_filter("T4", "include", ["10.0.0.8"])
        sw.reset()
        sid = senders.create("10.0.0.8", "A", interval_ms=30, count=5)
        wait_until(lambda: rx_count(sw, "P1") >= 5 and rx_count(sw, "P2") >= 5)
        time.sleep(0.3)
        check("同口两个订阅（T1白/T2黑）交叠接受同一源，P1 每包只转一份",
              rx_count(sw, "P1") == 5, f"P1实收={rx_count(sw, 'P1')} 期望=5")
        check("另一口 T4 也接受该源，P2 同样各收一份",
              rx_count(sw, "P2") == 5, f"P2实收={rx_count(sw, 'P2')} 期望=5")
        with sw.lock:
            term_rx = dict(sw.ports["P1"]["term_rx"])
        check("同口各终端共享该份拷贝（T1/T2/T3 各计 5）",
              term_rx == {"T1": 5, "T2": 5, "T3": 5}, str(term_rx))

        # ---------- 用例2：黑/白名单语义 ----------
        sw.set_filter("T2", "exclude", ["10.0.0.8"])  # T2 只不收 .8
        sw.reset()
        senders.create("10.0.0.7", "A", interval_ms=30, count=4)   # 仅 T2 接受
        senders.create("10.0.0.8", "A", interval_ms=30, count=4)   # T1/T4 接受，T2 拒
        senders.create("10.0.0.9", "A", interval_ms=30, count=4)   # 仅 T3 接受
        wait_until(lambda: rx_count(sw, "P1") >= 12 and rx_count(sw, "P2") >= 4)
        time.sleep(0.3)
        check("白/黑名单混合：P1 收齐 .7(T2) .8(T1) .9(T3) 共 12 包",
              rx_count(sw, "P1") == 12, f"P1实收={rx_count(sw, 'P1')} 期望=12")
        check("P2 的 T4 白名单只放 .8：实收 4 包",
              rx_count(sw, "P2") == 4, f"P2实收={rx_count(sw, 'P2')} 期望=4")

        # ---------- 用例3：续报超时只撤掉该终端的订阅 ----------
        sw.set_reporting("T1", False)
        sw.set_reporting("T2", False)
        ok = wait_until(lambda: not term_active(sw, "T1") and not term_active(sw, "T2"),
                        timeout=SUB_TIMEOUT + 2.0)
        check("停掉 T1/T2 续报后，其订阅超时被撤", ok)
        check("T3/T4 订阅不受影响",
              term_active(sw, "T3") and term_active(sw, "T4"))
        sw.reset()
        senders.create("10.0.0.8", "A", interval_ms=30, count=4)  # T1/T2 已撤，T3 拒
        senders.create("10.0.0.9", "A", interval_ms=30, count=4)  # T3 仍接受
        wait_until(lambda: rx_count(sw, "P2") >= 4 and rx_count(sw, "P1") >= 4)
        time.sleep(0.3)
        check("超时后 .8 不再转到 P1（仅剩 T3 且不收 .8），P1 只收 .9 的 4 包",
              rx_count(sw, "P1") == 4, f"P1实收={rx_count(sw, 'P1')} 期望=4")
        check("T4 未停续报，P2 仍收 .8 的 4 包",
              rx_count(sw, "P2") == 4, f"P2实收={rx_count(sw, 'P2')} 期望=4")
        # 恢复续报 → 重新生效
        sw.set_reporting("T1", True)
        ok = wait_until(lambda: term_active(sw, "T1"))
        sw.reset()
        senders.create("10.0.0.8", "A", interval_ms=30, count=2)
        wait_until(lambda: rx_count(sw, "P1") >= 2)
        time.sleep(0.2)
        check("T1 恢复续报后订阅重新生效，P1 再收 .8",
              ok and rx_count(sw, "P1") == 2, f"P1实收={rx_count(sw, 'P1')} 期望=2")

        # ---------- 用例4：名单整份生效，失败沿用原名单 ----------
        before = term_sources(sw, "T3")
        ok1, _ = sw.set_filter("T3", "include", ["10.0.0.9", "999.1.1.1"])
        check("含非法地址的整份修改被拒", not ok1)
        check("修改失败后沿用原名单", term_sources(sw, "T3") == before,
              f"当前={sorted(term_sources(sw, 'T3'))}")
        ok2, _ = sw.set_filter("T3", "include", ["::1"])
        check("IPv6 地址被拒（只接受 IPv4）", not ok2 and term_sources(sw, "T3") == before)
        ok3, _ = sw.set_filter("T3", "bogus", [])
        check("非法模式被拒", not ok3 and term_sources(sw, "T3") == before)
        ok4, _ = sw.set_filter("T3", "include", ["10.0.0.7", "10.0.0.7", " 10.0.0.7 "])
        check("合法整份替换生效并去重", ok4 and term_sources(sw, "T3") == {"10.0.0.7"})
        sw.reset()
        senders.create("10.0.0.9", "A", interval_ms=30, count=3)  # 已不在名单
        senders.create("10.0.0.7", "A", interval_ms=30, count=3)  # 新名单
        wait_until(lambda: rx_count(sw, "P1") >= 3)
        time.sleep(0.3)
        check("整份替换后旧源 .9 不再收、新源 .7 收 3 包",
              rx_count(sw, "P1") == 3, f"P1实收={rx_count(sw, 'P1')} 期望=3")

        # ---------- 用例5：接入口 B + 任意模拟源地址 ----------
        sw.set_filter("T4", "exclude", [])  # T4 收全部
        sw.reset()
        senders.create("203.0.113.99", "B", interval_ms=30, count=3)
        wait_until(lambda: rx_count(sw, "P2") >= 3)
        time.sleep(0.2)
        with sw.lock:
            ing_b_rx = sw.ingress["B"]["rx"]
        check("任意模拟源地址 203.0.113.99 经接入口 B 试发，P2 实收 3 包",
              rx_count(sw, "P2") == 3 and ing_b_rx == 3,
              f"P2实收={rx_count(sw, 'P2')} 接入口B收={ing_b_rx}")

        # ---------- 用例6：Flask API（若可用） ----------
        try:
            from app.web import create_app
        except ImportError:
            check("Flask API 用例（环境无 Flask，跳过）", True, "skipped")
        else:
            app = create_app(sw, senders, meta={"report_interval": REPORT_INTERVAL})
            c = app.test_client()
            r = c.get("/api/state")
            check("GET /api/state 返回 200 且含终端", r.status_code == 200 and
                  "T1" in r.get_json()["terminals"])
            r = c.post("/api/terminal/T3/filter",
                       json={"mode": "include", "sources": ["10.0.0.9", "bad"]})
            check("API 非法名单返回 400 且原名单不变",
                  r.status_code == 400 and term_sources(sw, "T3") == {"10.0.0.7"})
            r = c.post("/api/terminal/T3/filter",
                       json={"mode": "exclude", "sources": ["10.0.0.1"]})
            check("API 合法名单整份生效",
                  r.status_code == 200 and term_sources(sw, "T3") == {"10.0.0.1"})
            r = c.post("/api/terminal/T1/reporting", json={"enabled": False})
            check("API 停掉 T1 续报", r.status_code == 200 and not sw.terminals["T1"]["reporting"])
            c.post("/api/terminal/T1/reporting", json={"enabled": True})
            r = c.post("/api/senders", json={"src": "999.1.1.1", "ingress": "A"})
            check("API 非法模拟源地址返回 400", r.status_code == 400)
            r = c.post("/api/senders", json={"src": "198.51.100.2", "ingress": "A",
                                             "interval_ms": 30, "count": 3})
            ok = r.status_code == 200
            check("API 启动编号包试发", ok)
            if ok:
                sid = r.get_json()["id"]
                wait_until(lambda: not senders.state()[-1]["running"], timeout=3)
                sent = [s for s in senders.state() if s["id"] == sid][0]["sent"]
                check("编号包按数量发完（3 包）", sent == 3, f"已发={sent}")
                r = c.post(f"/api/senders/{sid}/stop")
                check("API 停止发送器", r.status_code == 200)

        # ---------- 用例7：共享判定缓存（两接入口复用、拒转计数、容量与失效） ----------
        def feed(sw, src, ingress="A", group=None):
            sw.handle_data(ingress, {"type": "data", "src": src,
                                     "group": group or sw.group, "seq": 1})

        def cache_size(sw):
            with sw.lock:
                return len(sw._decision_cache)

        def cache_has(sw, src, pname):
            with sw.lock:
                return (src, pname) in sw._decision_cache

        def cache_value(sw, src, pname):
            with sw.lock:
                return sw._decision_cache.get((src, pname))

        def hits(sw, pname):
            with sw.lock:
                return sw.ports[pname]["cache_hits"]

        # 用一个独立转发器：容量 10 便于验证 LRU；超时设大，避免后台清扫干扰
        sw2 = Switch(sub_timeout=20.0, control_addr=(BASE, 19200),
                     decision_cache_capacity=10)
        sw2.add_ingress("A", (BASE, 19211))
        sw2.add_ingress("B", (BASE, 19212))
        sw2.add_port("P1", (BASE, 19221), ["T1", "T2"])
        sw2.add_port("P2", (BASE, 19222), ["T3"])
        for t, p in [("T1", "P1"), ("T2", "P1"), ("T3", "P2")]:
            sw2.add_terminal(t, p)
        sw2.set_filter("T1", "include", ["10.0.0.8"])
        sw2.set_filter("T2", "exclude", [])
        sw2.set_filter("T3", "exclude", ["10.0.0.8"])  # P2 拒 .8、收其他
        for t in ("T1", "T2", "T3"):
            sw2.handle_report(t)
        try:
            # 7.1 首包逐终端查表，结论入缓存（P1 转发 / P2 拒转）
            feed(sw2, "10.0.0.8", "A")
            check("缓存：首包查表后按 (源,出口) 缓存两份结论",
                  cache_size(sw2) == 2 and
                  cache_value(sw2, "10.0.0.8", "P1") is True and
                  cache_value(sw2, "10.0.0.8", "P2") is False,
                  f"size={cache_size(sw2)}")
            check("缓存：拒转同样占用判定且不计转发",
                  sw2.ports["P2"]["tx_count"] == 0 and hits(sw2, "P2") == 0)

            # 7.2 接入口 B 同编码源：两个出口都复用 A 建立的判定
            feed(sw2, "10.0.0.8", "B")
            check("缓存：接入口 B 同源复用 A 的判定，两口各计一次命中",
                  hits(sw2, "P1") == 1 and hits(sw2, "P2") == 1,
                  f"P1命中={hits(sw2,'P1')} P2命中={hits(sw2,'P2')}")
            check("缓存：命中后转发/拒转结论不变（P1 转 2、P2 转 0）",
                  sw2.ports["P1"]["tx_count"] == 2 and sw2.ports["P2"]["tx_count"] == 0)
            feed(sw2, "10.0.0.8", "A")
            feed(sw2, "10.0.0.8", "B")
            check("缓存：连续试发逐包复用，拒转命中也累计（P1=3、P2=3）",
                  hits(sw2, "P1") == 3 and hits(sw2, "P2") == 3)

            # 7.3 固定容量 LRU：直接构造到容量上限，再插一条验证单条淘汰
            with sw2.lock:
                sw2._decision_cache.clear()
                for i in range(10):  # 填满容量 10，顺序即旧→新
                    sw2._decision_cache[(f"10.1.0.{i}", "P1")] = True
            feed(sw2, "10.0.0.55", "A")  # 新条目触发淘汰最旧的 10.1.0.0
            with sw2.lock:
                lru_keys = list(sw2._decision_cache.keys())
            check("缓存：超容量后 LRU 淘汰最久未用条目且容量不越界",
                  cache_size(sw2) == 10 and
                  ("10.1.0.0", "P1") not in lru_keys and
                  ("10.1.0.9", "P1") in lru_keys and
                  ("10.0.0.55", "P1") in lru_keys and
                  ("10.0.0.55", "P2") in lru_keys,
                  f"size={cache_size(sw2)} 最旧={lru_keys[0]}")

            # 重新播种一批稳定锚点条目，供 7.4~7.9 验证“其他源/另一出口保留”
            with sw2.lock:
                sw2._decision_cache.clear()
            for anchor in ("10.0.0.8", "10.0.0.7", "10.0.0.6"):
                feed(sw2, anchor, "A")
            anchor_size = cache_size(sw2)

            # 7.4 只延长有效期的续报不动缓存
            sw2.handle_report("T1")
            sw2.handle_report("T3")
            check("缓存：已生效终端的续报（仅延长有效期）保留全部判定",
                  cache_size(sw2) == anchor_size and hits(sw2, "P1") == 3)

            # 7.5 被拒的名单修改不动缓存
            ok_bad, _ = sw2.set_filter("T1", "include", ["10.0.0.8", "bad-ip"])
            ok_mode, _ = sw2.set_filter("T1", "bogus", [])
            check("缓存：被拒的名单修改不落库、判定原样保留",
                  not ok_bad and not ok_mode and
                  cache_has(sw2, "10.0.0.8", "P1") and cache_size(sw2) == anchor_size)

            # 7.6 同口只增删地址：仅涉及源失效，本口其他源与另一出口保留
            sw2.set_filter("T1", "include", ["10.0.0.8", "10.0.0.77"])  # 新增 .77
            check("缓存：单口名单增删只失效涉及源，其他源判定保留",
                  not cache_has(sw2, "10.0.0.8", "P1") and   # .8 被涉及 → 重判
                  cache_has(sw2, "10.0.0.7", "P1") and        # 本口其他源保留
                  cache_has(sw2, "10.0.0.7", "P2"))           # 另一出口全部保留
            # 重判后结论与之前一致（T1 白 .8、T2 全收 → P1 仍转发 .8）
            tx_before = sw2.ports["P1"]["tx_count"]
            feed(sw2, "10.0.0.8", "A")
            check("缓存：失效后重判结论正确（P1 仍转发 .8）",
                  cache_value(sw2, "10.0.0.8", "P1") is True and
                  sw2.ports["P1"]["tx_count"] == tx_before + 1,
                  f"tx={sw2.ports['P1']['tx_count']}")

            # 7.7 模式变更：整口失效，另一出口保留
            sw2.set_filter("T1", "exclude", ["10.0.0.8", "10.0.0.77"])
            check("缓存：模式变更使该出口整口失效，另一出口判定保留",
                  not cache_has(sw2, "10.0.0.7", "P1") and
                  cache_has(sw2, "10.0.0.7", "P2"))

            # 7.8 撤订/订阅生效触发整口失效，之后到达的包按新状态判定
            with sw2.lock:  # 模拟超时清扫撤订 T3 的失效动作
                sw2.terminals["T3"]["active"] = False
                sw2._invalidate_port_decisions("P2")
            check("缓存：撤订清扫后该出口判定全部失效",
                  not any(p == "P2" for _, p in sw2._decision_cache))
            p2_tx_before = sw2.ports["P2"]["tx_count"]
            feed(sw2, "10.0.0.9", "A")  # T3 已撤 → P2 拒转（缓存为 False）
            check("缓存：撤订后到达的包按新状态判定，P2 拒转 .9",
                  cache_value(sw2, "10.0.0.9", "P2") is False and
                  sw2.ports["P2"]["tx_count"] == p2_tx_before)
            sw2.handle_report("T3")      # 恢复续报 → 订阅生效，整口重判
            check("缓存：续报使订阅生效时该出口旧判定被清除",
                  not cache_has(sw2, "10.0.0.9", "P2"))
            feed(sw2, "10.0.0.9", "A")   # T3 黑名单不含 .9 → P2 转发
            check("缓存：订阅生效后按新状态判定，P2 转发 .9",
                  cache_value(sw2, "10.0.0.9", "P2") is True and
                  sw2.ports["P2"]["tx_count"] == p2_tx_before + 1)

            # 7.9 清空统计：命中计数归零，缓存判定保留可继续复用
            sw2.reset()
            check("缓存：清空统计后命中计数归零、判定保留",
                  hits(sw2, "P1") == 0 and hits(sw2, "P2") == 0 and
                  cache_size(sw2) > 0)
            feed(sw2, "10.0.0.9", "B")
            check("缓存：清空后复用既有判定仍计命中",
                  hits(sw2, "P1") == 1 and hits(sw2, "P2") == 1)
        finally:
            sw2.stop()
    finally:
        agents.stop()
        sw.stop()

    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n==== {len(RESULTS) - len(failed)}/{len(RESULTS)} 通过 ====")
    if failed:
        print("未通过：", *failed, sep="\n  - ")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
