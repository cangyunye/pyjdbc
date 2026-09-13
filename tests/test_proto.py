"""proto 帧协议与值编解码单测（无进程依赖）"""
import datetime
import unittest

from pyjdbc import proto


class TestValueCodec(unittest.TestCase):
    def roundtrip(self, v):
        buf = proto.encode_value(bytearray(), v)
        got, n = proto.decode_value(bytes(buf))
        self.assertEqual(n, len(buf))
        return got

    def test_null(self):
        self.assertIsNone(self.roundtrip(None))

    def test_bool(self):
        self.assertIs(self.roundtrip(True), True)
        self.assertIs(self.roundtrip(False), False)

    def test_int(self):
        self.assertEqual(self.roundtrip(42), 42)
        self.assertEqual(self.roundtrip(-2 ** 63), -2 ** 63)
        self.assertEqual(self.roundtrip(2 ** 63 - 1), 2 ** 63 - 1)

    def test_float(self):
        self.assertEqual(self.roundtrip(3.14), 3.14)

    def test_string(self):
        self.assertEqual(self.roundtrip("hello 世界"), "hello 世界")

    def test_bytes(self):
        self.assertEqual(self.roundtrip(b"\x00\x01\xff"), b"\x00\x01\xff")
        # bytes 不得被 str 同化
        self.assertIsInstance(self.roundtrip(b""), bytes)

    def test_datetime_with_tz(self):
        tz = datetime.timezone(datetime.timedelta(minutes=480))
        v = datetime.datetime(2026, 9, 11, 12, 0, 0, tzinfo=tz)
        got = self.roundtrip(v)
        self.assertEqual(gut := got.utcoffset(), datetime.timedelta(minutes=480))
        self.assertEqual(got.replace(tzinfo=None), v.replace(tzinfo=None))

    def test_datetime_tz0_is_utc(self):
        v = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
        got = self.roundtrip(v)
        self.assertEqual(got.utcoffset(), datetime.timedelta(0))

    def test_date_becomes_midnight_datetime(self):
        # 与 Java 侧一致：DATE 按当日午夜 DATETIME 编码
        got = self.roundtrip(datetime.date(2026, 9, 11))
        self.assertEqual(got.hour, 0)
        self.assertEqual(got.date(), datetime.date(2026, 9, 11))

    def test_decimal_keeps_plain_text(self):
        # DECIMAL 只出现在 sidecar → 客户端方向，手工构造 DECIMAL 帧测解码
        import struct as _s
        text = "12345.6700"
        raw = text.encode("utf-8")
        buf = bytes([proto.TAG_DECIMAL]) + _s.pack("<I", len(raw)) + raw
        got, n = proto.decode_value(buf)
        self.assertEqual(n, len(buf))
        self.assertEqual(str(got), "12345.6700")  # 不丢尾零

    def test_string_arg_stays_string(self):
        # 客户端参数里的 str 走 STRING 编码（DECIMAL 是 sidecar 专属方向）
        got = self.roundtrip("12345.6700")
        self.assertEqual(got, "12345.6700")

    def test_unsupported_type_rejected(self):
        with self.assertRaises(proto.ProtocolError):
            proto.encode_value(bytearray(), object())


class TestFrame(unittest.TestCase):
    def test_frame_roundtrip(self):
        import io
        buf = io.BytesIO()
        payload = b"\x01hello"
        proto.write_frame(buf, proto.FRAME_ROW_BATCH, payload)
        buf.seek(0)
        ftype, got = proto.read_frame(buf)
        self.assertEqual(ftype, proto.FRAME_ROW_BATCH)
        self.assertEqual(got, payload)

    def test_frame_size_bounds(self):
        import io
        # total=1（type 字节 + 空载荷）是合法下界
        buf = io.BytesIO()
        proto.write_frame(buf, proto.FRAME_RESPONSE, b"")
        buf.seek(0)
        ftype, payload = proto.read_frame(buf)
        self.assertEqual((ftype, payload), (proto.FRAME_RESPONSE, b""))
        # 读侧：长度头越界必须报错
        hdr = struct_pack_u32(1 << 25)
        with self.assertRaises(proto.ProtocolError):
            proto.read_frame(io.BytesIO(hdr))


def struct_pack_u32(v):
    import struct
    return struct.pack("<I", v)


class TestRequestAndRowBatch(unittest.TestCase):
    def test_encode_request(self):
        payload = proto.encode_request({"id": 7, "conn": 1, "op": "EXEC",
                                        "family": "mysql", "sql": "insert ?"},
                                       ["x", 3])
        (hlen,) = __import__("struct").unpack("<I", payload[:4])
        import json
        header = json.loads(payload[4:4 + hlen])
        self.assertEqual(header["id"], 7)
        rest = payload[4 + hlen:]
        vals = []
        while rest:
            v, n = proto.decode_value(rest)
            vals.append(v)
            rest = rest[n:]
        self.assertEqual(vals, ["x", 3])

    def test_decode_row_batch(self):
        # 线协议当前约定一行一帧（rowCount 恒为 1），多行用多帧表达
        buf = bytearray(struct_pack_u32(5) + struct_pack_u32(9) + struct_pack_u32(1))
        for v in ("a", None, 1):
            proto.encode_value(buf, v)
        conn, rid, rows, err = proto.decode_row_batch(bytes(buf))
        self.assertEqual((conn, rid, err), (5, 9, None))
        self.assertEqual(rows, [["a", None, 1]])

    def test_decode_row_batch_corrupt_routes_header(self):
        buf = bytearray(struct_pack_u32(5) + struct_pack_u32(9) + struct_pack_u32(1))
        buf.append(0xAB)  # 未知 tag
        conn, rid, rows, err = proto.decode_row_batch(bytes(buf))
        self.assertEqual((conn, rid, rows), (5, 9, None))
        self.assertIsNotNone(err)


if __name__ == "__main__":
    unittest.main()
