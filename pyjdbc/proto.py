"""pyjdbc 帧协议与值编解码。

与 owljdbc（Go 客户端）/ owl.agent（JVM sidecar）共享的二进制帧协议，
布局见 owljdbc 仓库 docs/protocol.md。全部整数小端。

帧结构: [u32 totalLen][u8 type][payload]
  totalLen = 1 + len(payload)，不含 4 字节长度头本身，1 <= totalLen <= 16 MiB。
"""
import datetime as _dt
import struct
from typing import Any, List, Optional, Tuple

FRAME_REQUEST = 0x01
FRAME_RESPONSE = 0x02
FRAME_ROW_BATCH = 0x03
FRAME_END = 0x04

MAX_FRAME_SIZE = 16 << 20  # 16 MiB

TAG_NULL = 0x00
TAG_BOOL = 0x01
TAG_INT64 = 0x02
TAG_FLOAT64 = 0x03
TAG_DECIMAL = 0x04
TAG_STRING = 0x05
TAG_BYTES = 0x06
TAG_DATETIME = 0x07
TAG_DATE = 0x08
TAG_TIME = 0x09


class ProtocolError(Exception):
    """帧协议级错误（帧长越界、半帧、未知 tag）。"""


def write_frame(w, ftype: int, payload: bytes) -> None:
    """写一整帧；调用方需自行保证整帧原子性（多线程下持写锁）。"""
    total = 1 + len(payload)
    if not (1 <= total <= MAX_FRAME_SIZE):
        raise ProtocolError(f"frame size out of range: {total}")
    w.write(struct.pack("<I", total))
    w.write(bytes([ftype]))
    w.write(payload)


def read_frame(r) -> Tuple[int, bytes]:
    """读一整帧，返回 (type, payload)。流结束抛 EOFError。"""
    hdr = _read_full(r, 4)
    (total,) = struct.unpack("<I", hdr)
    if total < 1:
        raise ProtocolError("frame too small")
    if total > MAX_FRAME_SIZE:
        raise ProtocolError("frame too large")
    buf = _read_full(r, total)
    return buf[0], buf[1:]


def _read_full(r, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = r.read(n - len(buf))
        if not chunk:
            if not buf:
                raise EOFError("stream closed")
            raise ProtocolError("short frame: stream closed mid-frame")
        buf.extend(chunk)
    return bytes(buf)


def encode_value(buf: bytearray, v: Any) -> bytearray:
    """按运行时类型把参数值追加到 buf（REQUEST 二进制参数区用）。"""
    if v is None:
        buf.append(TAG_NULL)
    elif isinstance(v, bool):
        buf.append(TAG_BOOL)
        buf.append(1 if v else 0)
    elif isinstance(v, int):
        buf.append(TAG_INT64)
        buf += struct.pack("<q", v)
    elif isinstance(v, float):
        buf.append(TAG_FLOAT64)
        buf += struct.pack("<d", v)
    elif isinstance(v, str):
        buf.append(TAG_STRING)
        b = v.encode("utf-8")
        buf += struct.pack("<I", len(b))
        buf += b
    elif isinstance(v, (bytes, bytearray)):
        buf.append(TAG_BYTES)
        buf += struct.pack("<I", len(v))
        buf += bytes(v)
    elif isinstance(v, _dt.datetime):
        buf.append(TAG_DATETIME)
        if v.tzinfo is None:
            # naive 按本地时区解释（与 JDBC setTimestamp 语义一致），往返后墙钟不变
            epoch_ms = int(v.timestamp() * 1000)
            minutes = int(v.astimezone().utcoffset().total_seconds() // 60)
        else:
            epoch_ms = int(v.timestamp() * 1000)
            minutes = int(v.utcoffset().total_seconds() // 60) if v.utcoffset() else 0
        buf += struct.pack("<q", epoch_ms)
        buf += struct.pack("<h", minutes)
    elif isinstance(v, _dt.date):
        # 与 Java 侧一致：DATE 按当日午夜 DATETIME 编码
        return encode_value(buf, _dt.datetime(v.year, v.month, v.day))
    elif isinstance(v, _dt.time):
        buf.append(TAG_TIME)
        b = v.isoformat(timespec="microseconds" if v.microsecond else "seconds").encode("utf-8")
        buf += struct.pack("<I", len(b))
        buf += b
    else:
        raise ProtocolError(f"encode_value: unsupported type {type(v)!r}")
    return buf


def decode_value(b: bytes) -> Tuple[Any, int]:
    """解码一个值，返回 (python 值, 消耗字节数)。"""
    if not b:
        raise ProtocolError("empty value")
    tag = b[0]
    if tag == TAG_NULL:
        return None, 1
    if tag == TAG_BOOL:
        if len(b) < 2:
            raise ProtocolError("short bool")
        return b[1] != 0, 2
    if tag == TAG_INT64:
        if len(b) < 9:
            raise ProtocolError("short int")
        return struct.unpack("<q", b[1:9])[0], 9
    if tag == TAG_FLOAT64:
        if len(b) < 9:
            raise ProtocolError("short float")
        return struct.unpack("<d", b[1:9])[0], 9
    if tag in (TAG_DECIMAL, TAG_STRING, TAG_BYTES, TAG_DATE, TAG_TIME):
        if len(b) < 5:
            raise ProtocolError("short len")
        (n,) = struct.unpack("<I", b[1:5])
        if len(b) < 5 + n:
            raise ProtocolError("short payload")
        payload = b[5:5 + n]
        if tag == TAG_BYTES:
            return bytes(payload), 5 + n
        text = payload.decode("utf-8")
        if tag == TAG_DECIMAL:
            return _Decimal(text), 5 + n
        return text, 5 + n
    if tag == TAG_DATETIME:
        if len(b) < 11:
            raise ProtocolError("short datetime")
        (ms,) = struct.unpack("<q", b[1:9])
        (minutes,) = struct.unpack("<h", b[9:11])
        tz = _dt.timezone.utc if minutes == 0 else _dt.timezone(_dt.timedelta(minutes=minutes))
        return _dt.datetime.fromtimestamp(ms / 1000, tz=tz), 11
    raise ProtocolError(f"unknown tag {tag}")


class _Decimal(str):
    """DECIMAL 保留原始文本（BigDecimal.toPlainString），由 dbapi 层转 decimal.Decimal。"""


def decode_row_batch(payload: bytes) -> Tuple[int, int, Optional[List[List[Any]]], Optional[Exception]]:
    """解码 ROW_BATCH: [u32 conn][u32 id][u32 rowCount][values...]

    头独立于值区域：值解码失败时仍返回已解析的 conn/id（rows=None, err 非 None），
    供读线程把错误路由回对应会话的在读流（fail-fast）。
    """
    if len(payload) < 12:
        raise ProtocolError("short rowbatch")
    conn, rid, count = struct.unpack("<III", payload[:12])
    rest = payload[12:]
    rows: List[List[Any]] = []
    try:
        for _ in range(count):
            row = []
            while rest:
                v, n = decode_value(rest)
                row.append(v)
                rest = rest[n:]
            rows.append(row)
    except ProtocolError as e:
        return conn, rid, None, e
    return conn, rid, rows, None


def encode_request(header: dict, args: List[Any]) -> bytes:
    """构造 REQUEST payload: [u32 headerLen][header JSON][binary args...]"""
    import json
    head = json.dumps(header, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    buf = bytearray(struct.pack("<I", len(head)))
    buf += head
    for a in args or []:
        encode_value(buf, a)
    return bytes(buf)


def parse_response(payload: bytes) -> dict:
    import json
    return json.loads(payload.decode("utf-8"))
