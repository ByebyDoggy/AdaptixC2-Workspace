#!/usr/bin/env python3
"""send_command 的 HTTP 轮询完成检测与首次同步等待（纯函数，ast 抽取）。"""
import ast
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "AdaptixC2_mcp.py"


def load(names):
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    picked = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    missing = set(names) - {n.name for n in picked}
    assert not missing, "source is missing functions: %s" % sorted(missing)
    ns = {"time": __import__("time")}
    exec(compile(ast.Module(body=picked, type_ignores=[]), str(SRC), "exec"), ns)
    return ns


class Clock:
    def __init__(self):
        self.t = 1000.0

    def now(self):
        return self.t

    def sleep(self, s):
        self.t += s


def task(tid, cmdline, text):
    return {"a_task_id": tid, "a_id": "ag", "a_cmdline": cmdline, "a_text": text}


def main():
    ns = load({"poll_command_output", "wait_first_sync"})
    poll, wait = ns["poll_command_output"], ns["wait_first_sync"]
    checks = 0
    # 1) 新任务一出现且稳定 → 返回输出与 task_id
    clk = Clock()
    calls = []

    def list_fn(agent):
        calls.append(1)
        return [task("old", "shell x", "x"), task("t1", "shell echo A", "A\n")]

    text, tid = poll("ag", "shell echo A", {"old"}, list_fn, 30, sleep_fn=clk.sleep, clock=clk.now)
    assert text == "A\n" and tid == "t1", (text, tid)
    assert len(calls) == 2, "第一次见到文本后要再确认一次未变化"
    checks += 2
    # 2) 只认 cmdline 完全相等、且不在 before_ids 里的新任务；空文本不算
    def list_fn2(agent):
        return [task("t2", "shell echo A; echo B", "AB"), task("t3", "shell echo A", "")]

    text, tid = poll("ag", "shell echo A", set(), list_fn2, 3, sleep_fn=clk.sleep, clock=clk.now)
    assert text is None and tid is None, (text, tid)
    checks += 1
    # 3) 超时 → (None, None)
    text, tid = poll("ag", "shell echo A", set(), lambda a: [], 2, sleep_fn=clk.sleep, clock=clk.now)
    assert (text, tid) == (None, None)
    checks += 1
    # 4) wait_first_sync：已就绪立即返回 True；未就绪等到截止返回 False
    class Ev:
        def __init__(self, set_):
            self.set_ = set_

        def is_set(self):
            return self.set_

        def wait(self, s):
            return self.set_

    assert wait(Ev(True), 60, sleep_fn=clk.sleep, clock=clk.now, interval=0.2) is True
    t0 = clk.t
    assert wait(Ev(False), 3, sleep_fn=clk.sleep, clock=clk.now, interval=0.5) is False
    assert clk.t - t0 >= 3
    checks += 3
    print("OK: %d assertions" % checks)


if __name__ == "__main__":
    main()
