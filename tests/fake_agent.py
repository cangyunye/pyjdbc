"""python 仿冒 owl.agent.Main —— 测试用 sidecar，独立实现同一帧协议。

独立于 pyjdbc.proto 编解码（双实现交叉验证）。行为路由按 SQL 关键字：
- "one_row"    → 1 行 [42]
- "types"      → 一行覆盖全部值类型（NULL/BOOL/INT/FLOAT/DECIMAL/STRING/BYTES/DATETIME/TIME）
- "empty"      → 0 行
- "midway_fail"→ 表头正常、随后 END(ok=false)（fail-fast）
- "bad_sql"    → 表头即失败 RESPONSE(ok=false)
- 其他         → 3 行 [[1],[2],[3]]
EXEC 恒返回 affected=7。
"""
import datetime
import json
import os
import struct
import sys
import threading

MAX_FRAME = 16 << 20

REQ, RESP, ROW_BATCH, END = 0x01, 0x02, 0x03, 0x04
NULL, BOOL, INT64, FLOAT64, DECIMAL, STRING, BYTES, DATETIME, DATE, TIME = range(10)


class Dec(str):
    """标记按 DECIMAL tag 编码的文本值（BigDecimal.toPlainString）。"""


def read_exact(r, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = r.read(n - len(buf))
        if not chunk:
            raise EOFError
        buf.extend(chunk)
    return bytes(buf)


def read_frame(r):
    (total,) = struct.unpack("<I", read_exact(r, 4))
    if not 1 <= total <= MAX_FRAME:
        raise ValueError("bad frame")
    buf = read_exact(r, total)
    return buf[0], buf[1:]


def write_frame(w, t, payload):
    w.write(struct.pack("<I", 1 + len(payload)))
    w.write(bytes([t]))
    w.write(payload)
    w.flush()


def decode_value(b):
    tag = b[0]
    if tag == NULL:
        return None, 1
    if tag == BOOL:
        return b[1] != 0, 2
    if tag == INT64:
        return struct.unpack("<q", b[1:9])[0], 9
    if tag == FLOAT64:
        return struct.unpack("<d", b[1:9])[0], 9
    if tag in (DECIMAL, STRING, BYTES, DATE, TIME):
        (n,) = struct.unpack("<I", b[1:5])
        raw = b[5:5 + n]
        return (raw if tag == BYTES else raw.decode("utf-8")), 5 + n
    if tag == DATETIME:
        ms = struct.unpack("<q", b[1:9])[0]
        (minutes,) = struct.unpack("<h", b[9:11])
        return datetime.datetime.fromtimestamp(
            ms / 1000, tz=datetime.timezone(datetime.timedelta(minutes=minutes))), 11
    raise ValueError(f"bad tag {tag}")


def encode_value(buf, v):
    if v is None:
        buf.append(NULL)
    elif isinstance(v, bool):
        buf.append(BOOL)
        buf.append(1 if v else 0)
    elif isinstance(v, int):
        buf.append(INT64)
        buf += struct.pack("<q", v)
    elif isinstance(v, float):
        buf.append(FLOAT64)
        buf += struct.pack("<d", v)
    elif isinstance(v, Dec):
        buf.append(DECIMAL)
        b = str(v).encode("utf-8")
        buf += struct.pack("<I", len(b))
        buf += b
    elif isinstance(v, (bytes, bytearray)):
        buf.append(BYTES)
        buf += struct.pack("<I", len(v))
        buf += bytes(v)
    elif isinstance(v, str):
        buf.append(STRING)
        b = v.encode("utf-8")
        buf += struct.pack("<I", len(b))
        buf += b
    elif isinstance(v, datetime.datetime):
        buf.append(DATETIME)
        ms = int(v.timestamp() * 1000)
        minutes = int(v.utcoffset().total_seconds() // 60) if v.utcoffset() else 0
        buf += struct.pack("<q", ms)
        buf += struct.pack("<h", minutes)
    else:
        raise ValueError(type(v))
    return buf


def parse_request(payload):
    (hlen,) = struct.unpack("<I", payload[:4])
    header = json.loads(payload[4:4 + hlen].decode("utf-8"))
    rest = payload[4 + hlen:]
    args = []
    while rest:
        v, n = decode_value(rest)
        args.append(v)
        rest = rest[n:]
    return header, args


def resp_frame(req, ok, err=None, cols=None, rows=0, affected=0):
    d = {"id": req["id"], "conn": req["conn"], "ok": ok}
    if err:
        d["error"] = err
    if cols is not None:
        d["cols"] = cols
    if rows > 0:
        d["rows"] = rows
    if affected > 0:
        d["affected"] = affected
    return RESP, json.dumps(d).encode("utf-8")


def end_frame(req, rows, err=None):
    d = {"id": req["id"], "conn": req["conn"], "ok": err is None, "rows": rows}
    if err:
        d["error"] = err
    return END, json.dumps(d).encode("utf-8")


def row_batch_frame(req, row):
    buf = bytearray(struct.pack("<III", req["conn"], req["id"], 1))
    for v in row:
        encode_value(buf, v)
    return ROW_BATCH, bytes(buf)


TYPES_ROW = [
    None,                       # NULL
    True,                       # BOOL
    42,                         # INT64
    3.14,                       # FLOAT64
    Dec("12345.6789"),          # DECIMAL（toPlainString 文本）
    "hello pyjdbc",             # STRING
    b"\x00\x01\xff",            # BYTES
    datetime.datetime(2026, 9, 11, 12, 0, 0,
                      tzinfo=datetime.timezone(datetime.timedelta(minutes=480))),
    "12:34:56",                 # TIME 文本
]

TYPES_COLS = [{"name": n, "type": t} for n, t in [
    ("V_NULL", "NULL"), ("V_BOOL", "BOOLEAN"), ("V_INT", "BIGINT"),
    ("V_FLOAT", "DOUBLE"), ("V_DEC", "DECIMAL"), ("V_STR", "VARCHAR"),
    ("V_BIN", "BLOB"), ("V_TS", "TIMESTAMP"), ("V_TIME", "TIME")]]


def handle(req, args, out):
    op = req["op"]
    if op == "PING":
        write_frame(out, *resp_frame(req, True))
    elif op == "CONNECT":
        write_frame(out, *resp_frame(req, True))
    elif op == "CLOSE":
        write_frame(out, *resp_frame(req, True))
    elif op in ("BEGIN", "COMMIT", "ROLLBACK"):
        write_frame(out, *resp_frame(req, True))
    elif op == "SHUTDOWN":
        os._exit(0)  # 与真实 agent 的 System.exit(0) 对齐
    elif op == "EXEC":
        write_frame(out, *resp_frame(req, True, affected=7))
    elif op == "QUERY":
        sql = (req.get("sql") or "")
        if "bad_sql" in sql:
            write_frame(out, *resp_frame(req, False, err="syntax error near ..."))
        elif "midway_fail" in sql:
            cols = [{"name": "ID", "type": "INT"}]
            write_frame(out, *resp_frame(req, True, cols=cols))
            write_frame(out, *row_batch_frame(req, [1]))
            write_frame(out, *end_frame(req, 1, err="midway boom"))
        elif "types" in sql:
            write_frame(out, *resp_frame(req, True, cols=TYPES_COLS))
            write_frame(out, *row_batch_frame(req, TYPES_ROW))
            write_frame(out, *end_frame(req, 1))
        elif "one_row" in sql:
            cols = [{"name": "ONE", "type": "INT"}]
            write_frame(out, *resp_frame(req, True, cols=cols))
            write_frame(out, *row_batch_frame(req, [42]))
            write_frame(out, *end_frame(req, 1))
        elif "empty" in sql:
            cols = [{"name": "A", "type": "INT"}, {"name": "B", "type": "VARCHAR"}]
            write_frame(out, *resp_frame(req, True, cols=cols))
            write_frame(out, *end_frame(req, 0))
        else:
            cols = [{"name": "ID", "type": "INT"}]
            write_frame(out, *resp_frame(req, True, cols=cols))
            for v in (1, 2, 3):
                write_frame(out, *row_batch_frame(req, [v]))
            write_frame(out, *end_frame(req, 3))
    else:
        write_frame(out, *resp_frame(req, False, err=f"unknown op {op}"))


def main():
    out = sys.stdout.buffer
    lock = threading.Lock()
    while True:
        try:
            ftype, payload = read_frame(sys.stdin.buffer)
        except EOFError:
            break
        if ftype != REQ:
            continue
        req, args = parse_request(payload)
        with lock:
            try:
                handle(req, args, out)
            except BrokenPipeError:
                break


if __name__ == "__main__":
    main()
