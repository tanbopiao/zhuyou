#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
烛幽 zhuyou — 单文件遥测观测台（纯标准库）

名字出处：「烛照幽微」。故障总藏在遥测的暗处：一条报错、一段抬升的
延迟、一个没人看的指标。zhuyou 做的就是这件事：把遥测收进一个 JSONL
文件，用查询语言把幽微处的浪头照亮。

核心能力（提炼自上游 PitotQL 思想）：
  1. ingest  —— 遥测记录（spans/logs/metrics）落一个 JSONL 文件
  2. query   —— 烛幽QL：`spans status:error duration>500ms | avg(duration) by service`
  3. MCP     —— stdio 服务，智能体可直接查询

如实边界（与上游的差距，不虚饰）：
  - 不做 OTLP/gRPC 接入、Parquet 存储、DuckDB 引擎、Web 界面、告警、
    内置调查智能体；只保留「文本查询语言 over 本地遥测文件」这一层。
  - 烛幽QL 是 PitotQL 的子集：支持过滤（比较/子串/in/between/存在性/
    否定/and-or-括号）、聚合（count/count_if/avg/sum/min/max）、
    分组、排序、限量；不支持时间桶 timeseries、SQL like、变量、词表补全。
  - 单文件 JSONL 存储，万级记录毫秒到秒级；更大规模请用上游。

用法：
  python3 zhuyou.py ingest --db t.jsonl [file]     # 落库（缺省读 stdin）
  python3 zhuyou.py query "Q" --db t.jsonl         # 查询
  python3 zhuyou.py reference                      # 查询语言速查
  python3 zhuyou.py --mcp                          # MCP stdio 服务
"""

import json
import os
import re
import sys
from datetime import datetime, timezone

ZHUYOU_VERSION = "0.1.0"

MAX_LINE_BYTES = 1 << 20          # 单行 1MB 上限
MAX_RECORDS_PER_INGEST = 100000   # 单次 ingest 记录数上限
MAX_QUERY_LEN = 4096              # 查询语句长度上限

SOURCES = ("spans", "logs", "metrics")

# 词表别名（小写归一）
ALIASES = {
    "status": {"ok": "ok", "success": "ok", "unset": "unset",
               "error": "error", "fail": "error", "failed": "error"},
    "kind": {"server": "server", "client": "client", "producer": "producer",
             "consumer": "consumer", "internal": "internal"},
    "severity": {"debug": "debug", "trace": "debug", "info": "info",
                 "warn": "warn", "warning": "warn", "error": "error",
                 "fatal": "fatal"},
    "type": {"counter": "counter", "gauge": "gauge", "histogram": "histogram"},
}

DURATION_RE = re.compile(r"^(\d+(?:\.\d+)?)(us|ms|s|m|h)$")
DURATION_MS = {"us": 0.001, "ms": 1.0, "s": 1000.0, "m": 60000.0, "h": 3600000.0}


class QueryError(Exception):
    """查询语言问题：带位置与修复建议，不崩溃。"""


# ============================================================
# 记录模型与落库
# ============================================================

def _norm_timestamp(value):
    """时间戳归一为 UTC ISO 字符串；同格式下字符串比较即时间比较。"""
    if not isinstance(value, str) or not value:
        return None
    text = value.strip()
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def normalize_record(raw):
    """校验并归一一条遥测记录；不合法返回 (None, 原因)。"""
    if not isinstance(raw, dict):
        return None, "记录必须是 JSON 对象"
    source = raw.get("source")
    if source not in SOURCES:
        return None, "source 必须是 %s 之一" % "/".join(SOURCES)
    rec = {"source": source}
    ts = _norm_timestamp(raw.get("timestamp"))
    if ts is None:
        ts = datetime.now(timezone.utc).isoformat()
    rec["timestamp"] = ts
    if source == "spans":
        rec["service"] = str(raw.get("service") or "unknown")
        rec["operation"] = str(raw.get("operation") or "unknown")
        status = ALIASES["status"].get(
            str(raw.get("status") or "unset").lower(), "unset")
        rec["status"] = status
        kind = ALIASES["kind"].get(
            str(raw.get("kind") or "internal").lower(), "internal")
        rec["kind"] = kind
        duration = raw.get("duration_ms")
        if duration is None and raw.get("duration") is not None:
            duration = parse_duration_value(raw["duration"])
        if duration is not None:
            try:
                duration = float(duration)
            except (TypeError, ValueError):
                return None, "duration_ms 必须是数字"
            if duration != duration or duration in (float("inf"), float("-inf")):
                return None, "duration_ms 非有限数"
        rec["duration_ms"] = duration
    elif source == "logs":
        rec["service"] = str(raw.get("service") or "unknown")
        severity = ALIASES["severity"].get(
            str(raw.get("severity") or "info").lower(), "info")
        rec["severity"] = severity
        rec["body"] = str(raw.get("body") or "")
    else:
        rec["name"] = str(raw.get("name") or "unknown")
        mtype = ALIASES["type"].get(
            str(raw.get("type") or "gauge").lower(), "gauge")
        rec["type"] = mtype
        try:
            rec["value"] = float(raw.get("value") or 0.0)
        except (TypeError, ValueError):
            return None, "value 必须是数字"
    attrs = raw.get("attributes")
    rec["attributes"] = attrs if isinstance(attrs, dict) else {}
    res = raw.get("resource")
    rec["resource"] = res if isinstance(res, dict) else {}
    return rec, None


def parse_duration_value(value):
    """'500ms'/'1.5s'/'2m'/'1h'/'250us' → 毫秒数；不合法返回 None。"""
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str):
        return None
    m = DURATION_RE.match(value.strip())
    if not m:
        return None
    return float(m.group(1)) * DURATION_MS[m.group(2)]


def ingest_records(lines, db_path):
    """逐行校验落库；返回 (accepted, rejected 明细)。"""
    accepted = 0
    rejected = []
    count = 0
    with open(db_path, "a", encoding="utf-8") as out:
        for lineno, line in enumerate(lines, 1):
            if count >= MAX_RECORDS_PER_INGEST:
                rejected.append({"line": lineno,
                                 "reason": "超过单次 %d 条上限，剩余未读"
                                           % MAX_RECORDS_PER_INGEST})
                break
            if len(line.encode("utf-8")) > MAX_LINE_BYTES:
                rejected.append({"line": lineno, "reason": "单行超过 1MB"})
                continue
            line = line.strip()
            if not line:
                continue
            try:
                raw = json.loads(line)
            except Exception:
                rejected.append({"line": lineno, "reason": "JSON 解析失败"})
                continue
            rec, reason = normalize_record(raw)
            if rec is None:
                rejected.append({"line": lineno, "reason": reason})
                continue
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")
            accepted += 1
            count += 1
    return accepted, rejected


def load_records(db_path):
    """读全部记录；坏行跳过并计数。"""
    records = []
    bad = 0
    with open(db_path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except Exception:
                bad += 1
                continue
            if isinstance(rec, dict) and rec.get("source") in SOURCES:
                records.append(rec)
            else:
                bad += 1
    return records, bad


# ============================================================
# 烛幽QL：词法
# ============================================================

OPERATORS = (":", "=", "!=", "<>", ">", ">=", "<", "<=", "~", "!~")


def tokenize(text):
    """返回 (kind, value) 列表；kind ∈ word/quoted/op/lparen/rparen。"""
    tokens = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
            continue
        if ch == "(":
            tokens.append(("lparen", "("))
            i += 1
            continue
        if ch == ")":
            tokens.append(("rparen", ")"))
            i += 1
            continue
        if ch == '"':
            buf = []
            i += 1
            closed = False
            while i < n:
                if text[i] == '"':
                    if i + 1 < n and text[i + 1] == '"':
                        buf.append('"')
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                buf.append(text[i])
                i += 1
            if not closed:
                raise QueryError("引号未闭合（位置 %d）；引号内用 \"\" 转义" % i)
            tokens.append(("quoted", "".join(buf)))
            continue
        if ch == "-" and i + 1 < n and (text[i + 1].isalpha()
                                        or text[i + 1] == '"'):
            # 到达顶层分派的 - 必在词项边界：否定前缀
            tokens.append(("neg", "-"))
            i += 1
            continue
        if ch == ",":
            tokens.append(("op", ","))
            i += 1
            continue
        if ch in ":=!<>~":
            two = text[i:i + 2]
            if two in ("!=", "<>", "!~"):
                tokens.append(("op", two))
                i += 2
                continue
            if ch in ":=><~":
                tokens.append(("op", ch))
                i += 1
                continue
            raise QueryError("无法识别的符号 %r（位置 %d）" % (ch, i))
        # 裸词：读到空白/括号/引号；运算符仅在紧邻时截断
        j = i
        buf = []
        while j < n:
            c = text[j]
            if c.isspace() or c in '()",':
                break
            if c in ":=!<>~" and j > i:
                break
            if c in ":=!<>~" and j == i:
                break
            buf.append(c)
            j += 1
        if not buf:
            raise QueryError("无法识别的字符 %r（位置 %d）" % (text[i], i))
        tokens.append(("word", "".join(buf)))
        i = j
    return tokens


def _prev_is_word_end(tokens):
    """否定前缀 - 允许出现在表达式开头或开括号后。"""
    return bool(tokens) and tokens[-1][0] == "lparen"


# ============================================================
# 烛幽QL：字段取值
# ============================================================

def field_value(rec, field):
    """解析字段路径，返回 (命中, 值)。

    - 裸名列：本 source 的标准列；duration 是 duration_ms 的别名
    - dotted：attributes['a.b'] / resource['k8s.pod.name']
    - attributes.x / resource.x：显式地图路径
    """
    if field == "duration":
        field = "duration_ms"
    if "." not in field:
        if field in rec:
            return True, rec[field]
        attrs = rec.get("attributes") or {}
        if field in attrs:
            return True, attrs[field]
        res = rec.get("resource") or {}
        if field in res:
            return True, res[field]
        return False, None
    parts = field.split(".")
    if parts[0] == "attributes":
        key = ".".join(parts[1:])
        attrs = rec.get("attributes") or {}
        return (key in attrs), attrs.get(key)
    if parts[0] == "resource":
        key = ".".join(parts[1:])
        res = rec.get("resource") or {}
        return (key in res), res.get(key)
    # 裸 dotted 名：先试 attributes 再试 resource
    attrs = rec.get("attributes") or {}
    if field in attrs:
        return True, attrs[field]
    res = rec.get("resource") or {}
    if field in res:
        return True, res[field]
    return False, None


def coerce_number(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


# ============================================================
# 烛幽QL：语法树与求值
# ============================================================

class Parser:
    def __init__(self, tokens):
        self.tokens = tokens
        self.pos = 0

    def peek(self):
        return self.tokens[self.pos] if self.pos < len(self.tokens) else None

    def next(self):
        tok = self.peek()
        if tok is not None:
            self.pos += 1
        return tok

    def at_word(self, *words):
        tok = self.peek()
        return (tok is not None and tok[0] == "word"
                and tok[1].lower() in words)

    # or_expr := and_expr (or and_expr)*
    def parse_or(self):
        left = self.parse_and()
        while self.at_word("or"):
            if left[0] == "and" and left[1] != "group":
                raise QueryError("混用 and 与 or 需要括号："
                                 "a:1 (b:2 or c:3) 或 (a:1 b:2) or c:3")
            self.next()
            right = self.parse_and()
            if right[0] == "and":
                raise QueryError("混用 and 与 or 需要括号："
                                 "a:1 (b:2 or c:3) 或 (a:1 b:2) or c:3")
            left = ("or", left, right)
        return left

    # and_expr := unary ( [and] unary )*
    def parse_and(self):
        left = self.parse_unary()
        while True:
            if self.at_word("and"):
                self.next()
                left = ("and", left, self.parse_unary())
                continue
            tok = self.peek()
            if tok is not None and tok[0] == "word" \
                    and tok[1].lower() == "or":
                break   # or 链交给上层
            if tok is None or tok[0] in ("word", "quoted", "neg", "lparen"):
                # 隐式 and：下一个是新的谓词开头（含括号组）
                if tok is not None and tok[0] == "word" \
                        and tok[1].lower() in ("by", "sort", "limit"):
                    break
                if tok is not None and tok[0] in ("word", "quoted", "neg",
                                                  "lparen"):
                    left = ("and", left, self.parse_unary())
                    continue
            break
        return left

    def parse_unary(self):
        if self.at_word("not"):
            self.next()
            return ("not", self.parse_unary())
        if self.peek() and self.peek()[0] == "neg":
            self.next()
            return ("not", self.parse_unary())
        if self.peek() and self.peek()[0] == "lparen":
            self.next()
            inner = self.parse_or()
            tok = self.next()
            if tok is None or tok[0] != "rparen":
                raise QueryError("括号不闭合；建议检查 or 链是否加了 ()")
            return ("group", inner)
        return self.parse_predicate()

    def parse_predicate(self):
        tok = self.next()
        if tok is None:
            raise QueryError("查询意外结束；示例：spans status:error")
        if tok[0] not in ("word", "quoted"):
            raise QueryError("期望字段名，得到 %r" % (tok[1],))
        field = tok[1]
        nxt = self.peek()
        if nxt is None:
            # 裸词：自由文本搜索 body/operation
            return ("contains", None, field)
        if nxt[0] == "op":
            op = self.next()[1]
            val = self.parse_value()
            return ("cmp", field, op, val)
        word = nxt[1].lower() if nxt[0] == "word" else None
        if word == "in":
            self.next()
            return ("in", field, self.parse_value_list(), False)
        if word == "between":
            self.next()
            low = self.parse_value()
            if not self.at_word("and"):
                raise QueryError("between 需要 and：field between a and b")
            self.next()
            high = self.parse_value()
            return ("between", field, low, high, False)
        if word == "is":
            self.next()
            neg2 = bool(self.at_word("not"))
            if neg2:
                self.next()
            if not self.at_word("null"):
                raise QueryError("is 后应为 null / is not null")
            self.next()
            return ("exists", field, neg2)
        # 裸词后跟裸词：第一个词是自由文本
        return ("contains", None, field)

    def parse_value(self):
        tok = self.next()
        if tok is None:
            raise QueryError("期望值，查询意外结束")
        if tok[0] in ("word", "quoted"):
            return tok[1]
        raise QueryError("期望值，得到 %r" % (tok[1],))

    def parse_value_list(self):
        tok = self.next()
        if tok is None or tok[0] != "lparen":
            raise QueryError("in 需要括号列表：field in (a, b)")
        values = []
        while True:
            tok = self.next()
            if tok is None:
                raise QueryError("in 列表未闭合")
            if tok[0] == "rparen":
                break
            if tok[0] in ("word", "quoted"):
                values.append(tok[1])
            elif tok[0] == "op" and tok[1] == ",":
                continue
            else:
                raise QueryError("in 列表中出现意外记号 %r" % (tok[1],))
        if not values:
            raise QueryError("in 列表不能为空")
        return values


def _cmp_op(op, left, right, field):
    """比较运算求值；缺值返回 None（NULL 语义）。"""
    if left is None:
        return None
    if op in (":", "="):
        if isinstance(field, str) and field in ALIASES:
            right = ALIASES[field].get(str(right).lower(), str(right).lower())
            return str(left).lower() == right
        ln, rn = coerce_number(left), coerce_number(right)
        if ln is not None and rn is not None:
            return ln == rn
        return str(left) == str(right)
    if op in ("!=", "<>"):
        eq = _cmp_op("=", left, right, field)
        return None if eq is None else (not eq)
    if op == "~":
        return str(right).lower() in str(left).lower()
    if op == "!~":
        return str(right).lower() not in str(left).lower()
    ln, rn = coerce_number(left), coerce_number(right)
    if ln is None or rn is None:
        ls, rs = str(left), str(right)
        if op == ">":
            return ls > rs
        if op == ">=":
            return ls >= rs
        if op == "<":
            return ls < rs
        if op == "<=":
            return ls <= rs
        return None
    if op == ">":
        return ln > rn
    if op == ">=":
        return ln >= rn
    if op == "<":
        return ln < rn
    if op == "<=":
        return ln <= rn
    return None


def eval_node(node, rec):
    """求过滤树；返回 True/False/None(None 视为不命中)。"""
    kind = node[0]
    if kind == "group":
        return eval_node(node[1], rec)
    if kind == "or":
        a = eval_node(node[1], rec)
        b = eval_node(node[2], rec)
        if a is True or b is True:
            return True
        if a is None or b is None:
            return None
        return False
    if kind == "and":
        a = eval_node(node[1], rec)
        if a is False:
            return False
        b = eval_node(node[2], rec)
        if b is False:
            return False
        if a is None or b is None:
            return None
        return True
    if kind == "not":
        inner = eval_node(node[1], rec)
        if inner is None:
            return True   # SQL 语义：否定缺值 → 命中（IS NULL 并入）
        return not inner
    if kind == "cmp":
        _, field, op, raw = node
        exists, value = field_value(rec, field)
        if not exists:
            return op == "!~"   # 缺值：仅 null 含入式排除命中
        if field == "duration_ms" and isinstance(raw, str):
            ms = parse_duration_value(raw)
            if ms is not None:
                raw = ms
        return bool(_cmp_op(op, value, raw, field))
    if kind == "in":
        _, field, values, _neg = node
        exists, value = field_value(rec, field)
        if not exists:
            return False
        for v in values:
            if _cmp_op("=", value, v, field):
                return True
        return False
    if kind == "between":
        _, field, low, high, _neg = node
        exists, value = field_value(rec, rec_field_name(field))
        if not exists:
            return False
        a = _cmp_op(">=", value, low, field)
        b = _cmp_op("<=", value, high, field)
        if a is None or b is None:
            return False
        return a and b
    if kind == "exists":
        _, field, negated = node
        exists, _ = field_value(rec, field)
        return (not exists) if negated else exists
    if kind == "contains":
        text = node[2]
        body = rec.get("body")
        if body is None:
            body = rec.get("operation")
        if body is None:
            return False
        return text.lower() in str(body).lower()
    raise QueryError("内部错误：未知节点 %r" % (kind,))


def rec_field_name(field):
    return "duration_ms" if field == "duration" else field


# ============================================================
# 烛幽QL：查询解析（source + filters + pipe）
# ============================================================

MEASURE_RE = re.compile(r"^(count|count_if|avg|sum|min|max)\s*\((.*)\)$")


def parse_query(text):
    """解析整条查询 → dict(source, filter, measures, by, sort, limit)。"""
    if not text or not text.strip():
        raise QueryError("查询为空；示例：spans status:error | count()")
    if len(text) > MAX_QUERY_LEN:
        raise QueryError("查询超过 %d 字符上限" % MAX_QUERY_LEN)
    text = text.strip()
    main, pipe = text, None
    if "|" in text:
        main, pipe = text.split("|", 1)
    tokens = tokenize(main)
    parser = Parser(tokens)
    tok = parser.next()
    if tok is None or tok[0] != "word" or tok[1].lower() not in SOURCES:
        raise QueryError("第一个词必须是数据源：%s；示例：spans status:error"
                         % "/".join(SOURCES))
    q = {"source": tok[1].lower(), "filter": None,
         "measures": [], "by": [], "sort": None, "limit": None}
    if parser.pos < len(parser.tokens):
        q["filter"] = parser.parse_or()
        if parser.pos < len(parser.tokens):
            raise QueryError("过滤器后有多余内容 %r"
                             % (parser.tokens[parser.pos][1],))
    if pipe:
        parse_pipe(pipe.strip(), q)
    return q


def parse_pipe(pipe, q):
    tokens = tokenize(pipe)
    i = 0
    # 聚合段：measure* [by f, f]
    while i < len(tokens):
        tok = tokens[i]
        if tok[0] == "word" and tok[1].lower() == "by":
            i += 1
            while i < len(tokens):
                t = tokens[i]
                if t[0] == "word" and t[1].lower() in ("sort", "limit"):
                    break
                if t[0] == "op" and t[1] == ",":
                    i += 1
                    continue
                if t[0] in ("word", "quoted"):
                    q["by"].append(t[1])
                    i += 1
                    continue
                raise QueryError("by 后应为字段列表")
            continue
        if tok[0] == "word" and tok[1].lower() == "sort":
            i += 1
            parts = []
            direction = "asc"
            while i < len(tokens):
                t = tokens[i]
                if t[0] == "op" and t[1] == ":":
                    i += 1
                    if i < len(tokens) and tokens[i][0] == "word" \
                            and tokens[i][1].lower() in ("asc", "desc"):
                        direction = tokens[i][1].lower()
                        i += 1
                    else:
                        raise QueryError("sort 键后 : 只能接 asc 或 desc")
                    break
                if t[0] == "word" and t[1].lower() == "limit":
                    break
                if t[0] == "word":
                    parts.append(t[1])
                    i += 1
                    continue
                if t[0] in ("lparen", "rparen"):
                    parts.append("(" if t[0] == "lparen" else ")")
                    i += 1
                    continue
                raise QueryError("sort 键出现意外记号 %r" % (t[1],))
            key = "".join(parts)
            mkey = MEASURE_RE.match(key)
            if mkey and mkey.group(1) != "count_if":
                arg = mkey.group(2).strip()
                key = measure_label(
                    (mkey.group(1), rec_field_name(arg) if arg else None))
            q["sort"] = (key, direction)
            continue
        if tok[0] == "word" and tok[1].lower() == "limit":
            i += 1
            if i >= len(tokens) or not tokens[i][1].isdigit():
                raise QueryError("limit 后应为非负整数")
            q["limit"] = int(tokens[i][1])
            i += 1
            continue
        if tok[0] in ("word", "quoted"):
            # 聚合函数被词法拆成 func ( arg )：重组
            if tok[0] == "word" and i + 1 < len(tokens) \
                    and tokens[i + 1][0] == "lparen":
                depth = 0
                arg_parts = []
                j = i + 1
                closed = False
                while j < len(tokens):
                    if tokens[j][0] == "lparen":
                        depth += 1
                    elif tokens[j][0] == "rparen":
                        depth -= 1
                        if depth == 0:
                            closed = True
                            j += 1
                            break
                    else:
                        arg_parts.append(str(tokens[j][1]))
                    j += 1
                if not closed:
                    raise QueryError("聚合函数括号未闭合：%s(" % tok[1])
                text_call = "%s(%s)" % (tok[1], " ".join(arg_parts))
                i = j
            else:
                text_call = tok[1]
                i += 1
            m = MEASURE_RE.match(text_call)
            if not m:
                raise QueryError("管道段只支持聚合/by/sort/limit；得到 %r"
                                 % (text_call,))
            func = m.group(1)
            arg = m.group(2).strip()
            if func == "count":
                if arg and arg != "*":
                    raise QueryError("count() 不接受参数；条件计数用 "
                                     "count_if(过滤)")
                q["measures"].append(("count", None))
            elif func == "count_if":
                if not arg:
                    raise QueryError("count_if 需要过滤参数")
                sub = parse_query(q["source"] + " " + arg)
                if sub["filter"] is None:
                    raise QueryError("count_if 参数必须是过滤条件")
                q["measures"].append(("count_if", sub["filter"]))
            else:
                if not arg:
                    raise QueryError("%s 需要字段参数" % func)
                q["measures"].append((func, rec_field_name(arg)))
            continue
        raise QueryError("管道段出现意外记号 %r" % (tok[1],))
    if not q["measures"] and not q["by"] and q["sort"] is None \
            and q["limit"] is None:
        raise QueryError("管道段为空")


def run_query(q, records):
    """执行查询 → (列名列表, 行列表)。"""
    rows = [r for r in records if r.get("source") == q["source"]]
    if q["filter"] is not None:
        rows = [r for r in rows
                if eval_node(q["filter"], r) is True]
    if not q["measures"]:
        rows.sort(key=lambda r: r.get("timestamp") or "", reverse=True)
        if q["limit"] is not None:
            rows = rows[:q["limit"]]
        return None, rows
    # 聚合
    groups = {}
    for r in rows:
        key = tuple(json.dumps(field_value(r, f)[1], ensure_ascii=False,
                               sort_keys=True)
                    if field_value(r, f)[0] else "∅" for f in q["by"])
        groups.setdefault(key, []).append(r)
    cols = [measure_label(m) for m in q["measures"]] + list(q["by"])
    out = []
    for key, grp in groups.items():
        row = []
        for func, arg in q["measures"]:
            row.append(compute_measure(func, arg, grp))
        for idx, f in enumerate(q["by"]):
            raw = key[idx]
            row.append(json.loads(raw) if raw != "∅" else None)
        out.append(row)
    if q["sort"]:
        skey, sdir = q["sort"]
        idx = cols.index(skey) if skey in cols else None
        if idx is None:
            raise QueryError("sort 键 %r 不在输出列中；可用：%s"
                             % (skey, ", ".join(cols)))
        out.sort(key=lambda r: (r[idx] is None,
                                r[idx] if r[idx] is not None else 0),
                 reverse=(sdir == "desc"))
    if q["limit"] is not None:
        out = out[:q["limit"]]
    return cols, out


def measure_label(measure):
    func, arg = measure
    if func == "count":
        return "count"
    return "%s(%s)" % (func, arg or "")


def compute_measure(func, arg, grp):
    if func == "count":
        return len(grp)
    if func == "count_if":
        return sum(1 for r in grp if eval_node(arg, r) is True)
    values = []
    for r in grp:
        exists, v = field_value(r, arg)
        if exists and v is not None:
            n = coerce_number(v)
            if n is not None:
                values.append(n)
    if not values:
        return None
    if func == "avg":
        return round(sum(values) / len(values), 4)
    if func == "sum":
        return round(sum(values), 4)
    if func == "min":
        return min(values)
    if func == "max":
        return max(values)
    return None


def format_table(cols, rows):
    if cols is None:
        return None
    if not rows:
        return "（0 行）"
    texts = [[("" if v is None else str(v)) for v in row] for row in rows]
    widths = [len(c) for c in cols]
    for row in texts:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    sep = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    out = [sep]
    out.append("| " + " | ".join(c.ljust(w) for c, w in zip(cols, widths)) + " |")
    out.append(sep)
    for row in texts:
        out.append("| " + " | ".join(c.ljust(w) for c, w in zip(row, widths)) + " |")
    out.append(sep)
    return "\n".join(out)


def execute(text, records):
    q = parse_query(text)
    cols, rows = run_query(q, records)
    if cols is None:
        return "%d 条记录" % len(rows)
    table = format_table(cols, rows)
    if cols is not None and q["measures"]:
        return table
    return table


# ============================================================
# 速查
# ============================================================

REFERENCE = """烛幽QL 速查（PitotQL 子集）
形状：source [过滤] [| 聚合 [by 字段,...] [sort 键[:asc|desc]] [limit n]]

数据源：spans / logs / metrics（必须是第一个词）

标准列：
  spans   service operation status(ok|error|unset) kind duration(ms)
  logs    service severity(debug|info|warn|error|fatal) body
  metrics name type(counter|gauge|histogram) value
  通用    timestamp attributes.* resource.*

运算符：: = != <> > >= < <= ~（子串） !~ in (..) between a and b
        is null / is not null；k:* 存在性；前缀 - 或 not 否定（缺值并入）
连接：空白或 and；or 链需整体或加括号
时长：duration>500ms（us/ms/s/m/h）；duration 是 duration_ms 别名
聚合：count() count_if(过滤) avg(f) sum(f) min(f) max(f)
管道：只支持聚合、by、sort、limit 一层；不支持时间桶与 SQL like

示例：
  spans status:error duration>500ms
  logs severity:error body ~ timeout
  spans http.response.status_code >= 500 | count() by service
  spans service:api | avg(duration) by operation sort avg(duration):desc limit 5
"""


# ============================================================
# MCP stdio 服务
# ============================================================

MCP_TOOLS = [
    {
        "name": "zhuyou_ingest",
        "description": "遥测记录落库：spans/logs/metrics JSON 对象列表追加到本地 JSONL。返回接受数与拒绝明细。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "records": {"type": "array", "items": {"type": "object"},
                            "description": "遥测记录列表，每条须含 source 字段"},
                "db": {"type": "string", "description": "JSONL 库路径，默认 ./zhuyou.jsonl"},
            },
            "required": ["records"],
        },
    },
    {
        "name": "zhuyou_query",
        "description": "用烛幽QL 查询本地遥测：spans status:error | count() by service",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "烛幽QL 语句"},
                "db": {"type": "string", "description": "JSONL 库路径，默认 ./zhuyou.jsonl"},
            },
            "required": ["query"],
        },
    },
    {
        "name": "zhuyou_reference",
        "description": "返回烛幽QL 速查全文。",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


def _rpc_result(msg_id, result):
    return json.dumps({"jsonrpc": "2.0", "id": msg_id, "result": result},
                      ensure_ascii=False)


def _rpc_error(msg_id, code, message):
    return json.dumps({"jsonrpc": "2.0", "id": msg_id,
                       "error": {"code": code, "message": message}},
                      ensure_ascii=False)


def mcp_handle(line):
    try:
        req = json.loads(line)
    except Exception:
        return _rpc_error(None, -32700, "Parse error")
    msg_id = req.get("id")
    method = req.get("method")
    params = req.get("params") or {}
    if method == "initialize":
        return _rpc_result(msg_id, {
            "protocolVersion": params.get("protocolVersion", "2025-06-18"),
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "zhuyou", "version": ZHUYOU_VERSION},
        })
    if method == "notifications/initialized":
        return None
    if method == "ping":
        return _rpc_result(msg_id, {})
    if method == "tools/list":
        return _rpc_result(msg_id, {"tools": MCP_TOOLS})
    if method == "tools/call":
        name = params.get("name")
        args = params.get("arguments") or {}
        try:
            if name == "zhuyou_ingest":
                records = args.get("records")
                if not isinstance(records, list) or not records:
                    return _rpc_result(msg_id, {"content": [{
                        "type": "text", "isError": True,
                        "text": "records 必须是非空对象列表"}]})
                db = args.get("db") or "zhuyou.jsonl"
                lines = [json.dumps(r, ensure_ascii=False) for r in records]
                accepted, rejected = ingest_records(lines, db)
                text = "接受 %d 条，拒绝 %d 条" % (accepted, len(rejected))
                if rejected:
                    text += "：" + json.dumps(rejected[:5], ensure_ascii=False)
                return _rpc_result(msg_id, {
                    "content": [{"type": "text", "text": text}]})
            if name == "zhuyou_query":
                query = args.get("query") or ""
                db = args.get("db") or "zhuyou.jsonl"
                if not os.path.exists(db):
                    return _rpc_result(msg_id, {"content": [{
                        "type": "text", "isError": True,
                        "text": "库不存在：%s（先 zhuyou_ingest）" % db}]})
                records, _bad = load_records(db)
                try:
                    out = execute(query, records)
                except QueryError as e:
                    out = "查询问题：%s" % e
                return _rpc_result(msg_id, {
                    "content": [{"type": "text", "text": out}]})
            if name == "zhuyou_reference":
                return _rpc_result(msg_id, {
                    "content": [{"type": "text", "text": REFERENCE}]})
            return _rpc_error(msg_id, -32602, "unknown tool: %s" % name)
        except Exception as e:
            return _rpc_error(msg_id, -32603, "Internal error: %s" % e)
    return _rpc_error(msg_id, -32601, "Method not found: %s" % method)


def mcp_serve():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            resp = mcp_handle(line)
        except Exception as e:
            resp = _rpc_error(None, -32603, "Internal error: %s" % e)
        if resp:
            sys.stdout.write(resp + "\n")
            sys.stdout.flush()


# ============================================================
# CLI
# ============================================================

def main():
    import argparse
    ap = argparse.ArgumentParser(
        add_help=False,
        description="烛幽 zhuyou — 单文件遥测观测台（观水有术，必观其澜）")
    ap.add_argument("command", nargs="?", default=None,
                    help="ingest / query / reference")
    ap.add_argument("query_text", nargs="?", default=None,
                    help="query 命令的查询语句")
    ap.add_argument("--db", default="zhuyou.jsonl", help="JSONL 库路径")
    ap.add_argument("--file", default=None, help="ingest 输入文件（缺省 stdin）")
    ap.add_argument("--mcp", action="store_true", help="以 MCP stdio 服务运行")
    ap.add_argument("--version", action="store_true")
    args = ap.parse_args()

    if args.version:
        print(ZHUYOU_VERSION)
        return 0
    if args.mcp:
        mcp_serve()
        return 0

    if args.command == "reference":
        print(REFERENCE)
        return 0

    if args.command == "ingest":
        if args.file:
            with open(args.file, "r", encoding="utf-8") as fh:
                lines = fh.readlines()
        else:
            lines = sys.stdin.readlines()
        accepted, rejected = ingest_records(lines, args.db)
        print("烛幽：接受 %d 条，拒绝 %d 条 → %s"
              % (accepted, len(rejected), args.db))
        for r in rejected[:10]:
            print("  拒绝 第%d行：%s" % (r["line"], r["reason"]))
        return 0

    if args.command == "query":
        if not args.query_text:
            print("用法：zhuyou.py query \"spans status:error\" --db t.jsonl")
            return 2
        if not os.path.exists(args.db):
            print("库不存在：%s（先 ingest）" % args.db)
            return 2
        records, bad = load_records(args.db)
        try:
            print(execute(args.query_text, records))
        except QueryError as e:
            print("查询问题：%s" % e)
            return 1
        return 0

    print("用法：zhuyou.py ingest|query|reference [--db t.jsonl] [--mcp]")
    return 2


if __name__ == "__main__":
    sys.exit(main())
