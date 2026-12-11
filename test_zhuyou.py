#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""烛幽 zhuyou 红蓝自攻测试：功能样例 + 对抗样例 + MCP 断言。"""
import json
import os
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import zhuyou  # noqa: E402

PASS, FAIL = 0, []


def check(name, cond, detail=""):
    global PASS
    if cond:
        PASS += 1
        print("  PASS %s" % name)
    else:
        FAIL.append(name)
        print("  FAIL %s  %s" % (name, detail))


def mkdb(tmp, records):
    path = os.path.join(tmp, "t.jsonl")
    lines = [json.dumps(r, ensure_ascii=False) for r in records]
    accepted, rejected = zhuyou.ingest_records(lines, path)
    assert not rejected, rejected
    return path


SAMPLE = [
    {"source": "spans", "service": "api", "operation": "GET /users",
     "status": "ok", "duration": "120ms", "timestamp": "2026-12-12T00:00:00Z",
     "attributes": {"http.response.status_code": 200, "region": "cn-north"}},
    {"source": "spans", "service": "api", "operation": "GET /users",
     "status": "error", "duration": "900ms", "timestamp": "2026-12-12T00:00:01Z",
     "attributes": {"http.response.status_code": 500}},
    {"source": "spans", "service": "worker", "operation": "enqueue",
     "status": "ok", "duration": 0.25, "timestamp": "2026-12-12T00:00:02Z",
     "attributes": {}},
    {"source": "logs", "service": "api", "severity": "warn",
     "body": "connection timeout to db", "timestamp": "2026-12-12T00:00:03Z"},
    {"source": "logs", "service": "api", "severity": "error",
     "body": "upstream refused", "timestamp": "2026-12-12T00:00:04Z"},
    {"source": "metrics", "name": "cpu", "type": "gauge", "value": 0.7,
     "timestamp": "2026-12-12T00:00:05Z"},
]


def main():
    tmp = tempfile.mkdtemp(prefix="zhuyou-test-")
    db = mkdb(tmp, SAMPLE)
    records, bad = zhuyou.load_records(db)
    check("T1 落库读回", len(records) == 6 and bad == 0)

    out = zhuyou.execute("spans status:error", records)
    check("T2 别名等值过滤", "1 条记录" in out, out)

    out = zhuyou.execute("spans duration>500ms", records)
    check("T3 时长字面量", "1 条记录" in out, out)

    out = zhuyou.execute("logs body ~ timeout", records)
    check("T4 子串过滤", "1 条记录" in out, out)

    out = zhuyou.execute("spans service in (api, worker)", records)
    check("T5 in 列表", "3 条记录" in out, out)

    out = zhuyou.execute(
        "spans http.response.status_code between 400 and 599", records)
    check("T6 between 走属性", "1 条记录" in out, out)

    out = zhuyou.execute("spans -status:error", records)
    check("T7 否定含缺值", "2 条记录" in out, out)

    out = zhuyou.execute("spans status:ok (service:api or service:worker)",
                          records)
    check("T8 括号 or 链", "2 条记录" in out, out)

    out = zhuyou.execute("spans region:cn-north", records)
    check("T9 裸点属性路径", "1 条记录" in out, out)

    out = zhuyou.execute("spans | count() by service", records)
    check("T10 count by 分组", "api" in out and "worker" in out, out)

    out = zhuyou.execute(
        "spans | avg(duration) by operation sort avg(duration):desc limit 1",
        records)
    check("T11 聚合排序限量", "GET /users" in out and "worker" not in out, out)

    out = zhuyou.execute("metrics | sum(value)", records)
    check("T12 sum 聚合", "0.7" in out, out)

    try:
        zhuyou.parse_query("spans status:")
        check("T13 畸形查询不崩", False)
    except zhuyou.QueryError:
        check("T13 畸形查询不崩", True)

    try:
        zhuyou.parse_query("spans a:1 b:2 or c:3")
        check("T14 混连 or 报诊断", False, "应报错")
    except zhuyou.QueryError:
        check("T14 混连 or 报诊断", True)

    try:
        zhuyou.parse_query("x" * 5000)
        check("T15 超长查询拒绝", False)
    except zhuyou.QueryError:
        check("T15 超长查询拒绝", True)

    lines = ['{"source":"spans","duration_ms":"abc"}', "not-json", "[]",
             "x" * (2 << 20)]
    acc, rej = zhuyou.ingest_records(lines, os.path.join(tmp, "bad.jsonl"))
    check("T16 坏行全拒不崩", acc == 0 and len(rej) == 4,
          json.dumps(rej, ensure_ascii=False))

    out = zhuyou.execute("spans status:ok", [])
    check("T17 空库查询", "0 条记录" in out, out)

    out = zhuyou.execute('logs body ~ "连接"', records)
    check("T18 unicode 查询", "0 条记录" in out, out)

    # 性能：1 万条
    big = [{"source": "spans", "service": "s%d" % (i % 10),
            "operation": "op", "status": "ok" if i % 3 else "error",
            "duration_ms": i % 1000, "timestamp": "2026-12-12T00:00:00Z"}
           for i in range(10000)]
    t0 = time.time()
    out = zhuyou.execute("spans status:error duration>500ms | count() by service",
                          big)
    dt = time.time() - t0
    check("T19 万条聚合<3s", dt < 3.0, "%.2fs" % dt)

    # MCP 往返
    proc = subprocess.run(
        [sys.executable, os.path.join(HERE, "zhuyou.py"), "--mcp"],
        input="\n".join([
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                        "params": {}}),
            json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
            json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                        "params": {"name": "zhuyou_ingest",
                                   "arguments": {"records": SAMPLE[:2],
                                                 "db": os.path.join(tmp, "m.jsonl")}}}),
            json.dumps({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
                        "params": {"name": "zhuyou_query",
                                   "arguments": {"query": "spans status:error",
                                                 "db": os.path.join(tmp, "m.jsonl")}}}),
            json.dumps({"jsonrpc": "2.0", "id": 5, "method": "tools/call",
                        "params": {"name": "zhuyou_query",
                                   "arguments": {"query": "spans status:",
                                                 "db": os.path.join(tmp, "m.jsonl")}}}),
        ]) + "\n",
        capture_output=True, text=True, timeout=30)
    replies = {}
    for line in proc.stdout.splitlines():
        try:
            msg = json.loads(line)
            if "id" in msg:
                replies[msg["id"]] = msg
        except Exception:
            pass
    check("T20 MCP initialize", replies.get(1, {}).get("result", {})
          .get("serverInfo", {}).get("name") == "zhuyou")
    check("T21 MCP tools/list", len(replies.get(2, {}).get("result", {})
          .get("tools", [])) == 3)
    check("T22 MCP ingest", "接受 2 条" in replies.get(3, {})
          .get("result", {}).get("content", [{}])[0].get("text", ""))
    check("T23 MCP query 命中", "1 条记录" in replies.get(4, {})
          .get("result", {}).get("content", [{}])[0].get("text", ""))
    check("T24 MCP 坏查询返回诊断不崩", "查询问题" in replies.get(5, {})
          .get("result", {}).get("content", [{}])[0].get("text", ""))

    print("")
    print("红蓝自攻：%d 通过 / %d 失败" % (PASS, len(FAIL)))
    if FAIL:
        print("失败项：%s" % ", ".join(FAIL))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
