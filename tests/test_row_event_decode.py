import struct
import unittest
from types import SimpleNamespace

from pymysqlbinlog.event_type import WRITE_ROWS_EVENT
from pymysqlbinlog.filed_type import MYSQL_TYPE_BLOB, MYSQL_TYPE_STRING
from pymysqlbinlog.row_event import row_event


def _make_event_header(event_type=WRITE_ROWS_EVENT):
    # 19-byte MySQL binlog v4 event header: timestamp(4), type(1), server_id(4), event_size(4), log_pos(4), flags(2)
    return struct.pack("<IBIIIH", 0, event_type, 1, 19, 19, 0)


class TestRowEventNonUtf8Decode(unittest.TestCase):
    def test_mysql_type_string_non_utf8_bytes(self):
        # 2 columns: MYSQL_TYPE_STRING (valid UTF-8) and MYSQL_TYPE_STRING (non-UTF-8 bytes like 0xb8)
        # metadata for STRING: 2 bytes big-endian: (MYSQL_TYPE_STRING << 8) | max_len
        meta_col1 = struct.pack(">H", (MYSQL_TYPE_STRING << 8) | 16)
        meta_col2 = struct.pack(">H", (MYSQL_TYPE_STRING << 8) | 16)
        tablemap = SimpleNamespace(
            column_count=2,
            null_bits_boolean=[False, False],
            column_type=[MYSQL_TYPE_STRING, MYSQL_TYPE_STRING],
            metadata=meta_col1 + meta_col2,
        )

        val1 = "中文测试".encode("utf-8")
        val2 = b"\xb8\xdf\x00\xff"
        # null_bitmap (1 byte for 2 cols, 0 = none null) + len1(1) + val1 + len2(1) + val2
        row_bdata = bytes([0x00, len(val1)]) + val1 + bytes([len(val2)]) + val2

        ev = row_event(bdata=row_bdata, tablemap=tablemap, event_header=_make_event_header(), verbose=0)
        ev.width = 2
        ev.cols = (1 << 64) - 1
        _, _, row, _ = ev._read_row(0b11)

        self.assertEqual(row[0], "中文测试")
        self.assertEqual(row[1], val2.hex())

    def test_mysql_type_blob_non_utf8_bytes(self):
        # 2 columns: MYSQL_TYPE_BLOB (valid UTF-8 text) and MYSQL_TYPE_BLOB (non-UTF-8 binary)
        # metadata for BLOB: 1 byte length-prefix size (e.g. 2 for BLOB/TEXT)
        tablemap = SimpleNamespace(
            column_count=2,
            null_bits_boolean=[False, False],
            column_type=[MYSQL_TYPE_BLOB, MYSQL_TYPE_BLOB],
            metadata=bytes([2, 2]),
        )

        val1 = "hello world".encode("utf-8")
        val2 = b"\x89PNG\r\n\x1a\n\xb8\xff"
        row_bdata = (
            bytes([0x00])
            + struct.pack("<H", len(val1))
            + val1
            + struct.pack("<H", len(val2))
            + val2
        )

        ev = row_event(bdata=row_bdata, tablemap=tablemap, event_header=_make_event_header(), verbose=0)
        ev.width = 2
        ev.cols = (1 << 64) - 1
        _, _, row, _ = ev._read_row(0b11)

        self.assertEqual(row[0], "hello world")
        self.assertEqual(row[1], val2.hex())


if __name__ == "__main__":
    unittest.main()
