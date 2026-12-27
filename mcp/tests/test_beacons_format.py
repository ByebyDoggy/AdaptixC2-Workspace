#!/usr/bin/env python3
"""format_beacons / agent_status 文案断言（ast 抽取纯函数，不 import 服务端模块）。"""
import ast
import os
import pathlib
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "AdaptixC2_mcp.py"


def load_funcs(names, consts):
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    picked = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in names:
            picked.append(node)
        elif isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id in consts for t in node.targets):
            picked.append(node)
    missing = set(names) - {n.name for n in picked if isinstance(n, ast.FunctionDef)}
    assert not missing, "source is missing functions: %s" % sorted(missing)
    ns = {"os": os, "time": time, "json": __import__("json")}
    exec(compile(ast.Module(body=picked, type_ignores=[]), str(SRC), "exec"), ns)
    return ns


def agent(aid, mark, last_cmd=0, computer="c", async_=False, listener="cfgopher", ip="1.1.1.1", last_tick=None):
    return {"id": aid, "name": "", "listener": listener, "computer": computer, "username": "root",
            "os": 2, "arch": "x64", "pid": "1", "process": ".g", "internal_ip": ip, "external_ip": ip,
            "elevated": True, "sleep": 0, "async": async_, "mark": mark,
            "connected": mark not in ("Disconnect", "Terminated"),
            "last_tick": last_tick if last_tick is not None else 1000.0, "last_cmd": last_cmd}


def main():
    ns = load_funcs({"_agent_stale", "format_beacons", "_beacon_match", "_beacon_rank"}, {"_DEAD_MARKS"})
    fmt, stale = ns["format_beacons"], ns["_agent_stale"]
    now = 10_000.0
    agents = {}
    for i in range(5000):
        agents["dead%04d" % i] = agent("dead%04d" % i, "Disconnect", computer="dead-host-%d" % i)
    agents["up1"] = agent("up1", "", last_cmd=now - 30)
    agents["att2"] = agent("att2", "", last_cmd=0, computer="attached-two")
    agents["async3"] = agent("async3", "", last_tick=now - 10, async_=True, listener="https1")
    agents["stale4"] = agent("stale4", "Disconnect", last_cmd=now - 9000, ip="10.0.0.4")
    agents["stale4"]["connected"] = False

    checks = 0
    # 1) 默认：隐藏 stale，有表头，有限行，在线优先
    out = fmt(agents, now=now)
    head = out.splitlines()[0]
    assert head.startswith("# agents: total=5004 attached=3 stale=5001 | showing 3 (online=3, stale=0) | limit=40 hidden_by_limit=0"), head
    body = out.splitlines()[1:]
    assert len(body) == 3 and not any("[STALE]" in l for l in body), body
    assert any("up1" in l and "conn=up" in l for l in body[:2]), body[:2]  # 在线证据者优先；异步 beacon 可能排更前
    checks += 3
    # 2) include_stale=True：仍限量，带 +N more 提示
    out = fmt(agents, now=now, include_stale=True, limit=5)
    head = out.splitlines()[0]
    assert "stale=5001" in head and "showing 5" in head and "hidden_by_limit=4999" in head, head
    assert out.rstrip().endswith("(+4999 more; narrow with match=/listener=/os= or raise limit)"), out.splitlines()[-1]
    checks += 2
    # 3) online_only 与 include_stale 同时给：只留在线
    out = fmt(agents, now=now, include_stale=True, online_only=True, limit=50)
    assert "showing 3 (online=3, stale=0)" in out.splitlines()[0], out.splitlines()[0]
    checks += 1
    # 4) match= 按 id/主机名/IP 子串过滤（不区分大小写）
    out = fmt(agents, now=now, include_stale=True, match="TWO")
    lines = out.splitlines()
    assert "showing 1" in lines[0] and "att2" in lines[1] and "attached-two" in lines[1], lines[:2]
    out = fmt(agents, now=now, include_stale=True, match="10.0.0.4")
    assert "stale4" in out.splitlines()[1], out.splitlines()[:2]
    checks += 2
    # 5) listener= 过滤
    out = fmt(agents, now=now, listener="https1")
    assert "showing 1" in out.splitlines()[0] and "async3" in out.splitlines()[1], out.splitlines()[:2]
    checks += 1
    # 6) 全部被筛掉时的提示
    out = fmt(agents, now=now, match="no-such-host")
    assert out.startswith("# agents: total=5004") and "showing 0" in out.splitlines()[0], out.splitlines()[0]
    checks += 1
    # 7) 过滤只影响展示，stale 判定函数本身不变
    assert stale(agents["stale4"], now) is True and stale(agents["up1"], now) is False
    checks += 1
    # 8) agent_status 文案
    ns2 = load_funcs({"format_agent_status"}, set())
    st = ns2["format_agent_status"](agents["up1"], "up1", probe_result="up", probe_elapsed=1.2, now=now)
    assert st.startswith("agent up1: known=True mark='' conn=up last_cmd=30s ago") and st.endswith("probe=up (1.2s)"), st
    st = ns2["format_agent_status"](agents["stale4"], "stale4", probe_result="down", probe_elapsed=60.0, now=now)
    assert "conn=down" in st and "probe=down (timeout/no reply after 60.0s)" in st, st
    st = ns2["format_agent_status"](None, "nope", probe_result=None, probe_elapsed=0, now=now)
    assert st == "agent nope: unknown agent_id (not in live_agents; it may be unregistered or removed)", st
    checks += 3
    print("OK: %d assertions" % checks)


if __name__ == "__main__":
    main()
