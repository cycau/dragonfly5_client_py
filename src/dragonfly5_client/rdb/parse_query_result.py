# Copyright 2025 kg.sai. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import base64
import json
import struct
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable

from .types import (
    BIN_END_OF_ROWS,
    BIN_PROTO_VERSION,
    BIN_TRAILER_ERROR,
    WIRE_BOOL0,
    WIRE_BOOL1,
    WIRE_BYTES,
    WIRE_DATETIME,
    WIRE_FLOAT32,
    WIRE_FLOAT64,
    WIRE_INT8,
    WIRE_INT16,
    WIRE_INT32,
    WIRE_INT64,
    WIRE_NULL,
    WIRE_STRING,
    WIRE_UINT8,
    WIRE_UINT16,
    WIRE_UINT32,
    WIRE_UINT64,
    ColumnMeta,
    HaveError,
    QueryResponse,
    Record,
    Records,
    ResponseResult,
)

# Type alias for restore functions that mutate a row in-place
RestoreFn = Callable[[list[Any], int], HaveError | None]


def parse_query_result(
    resp: ResponseResult,
) -> tuple[Records | None, HaveError | None]:
    result = QueryResponse()

    if "octet" in resp.content_type:
        err = _parse_binary_query_result(resp.body, result)
        if err is not None:
            return None, err
    elif "json" in resp.content_type:
        err = _parse_json_query_result(resp.body, result)
        if err is not None:
            return None, err
    else:
        return None, HaveError(
            "UnsupportedContentType",
            f"unsupported content type: {resp.content_type}",
        )

    return _make_records(result)


# ---------------------------------------------------------------------------
# JSON parsing
# ---------------------------------------------------------------------------

def _parse_json_query_result(
    data: bytes, result: QueryResponse
) -> HaveError | None:
    try:
        parsed = json.loads(data)
    except Exception as e:
        return HaveError("ResponseBodyJSONDecodeError", str(e))

    raw_meta = parsed.get("meta") or []
    result.meta = []
    for m in raw_meta:
        result.meta.append(
            ColumnMeta(
                name=m.get("name", ""),
                db_type=m.get("dbType", ""),
                wire_type=m.get("wireType", 0),
                nullable=bool(m.get("nullable", False)),
            )
        )
    result.rows = parsed.get("rows") or []
    result.total_count = parsed.get("totalCount", 0)
    result.elapsed_time_us = parsed.get("elapsedTimeUs", 0)

    restore_fns = [_restore_json_type_fn(col.wire_type) for col in result.meta]

    for i, row in enumerate(result.rows):
        for j in range(len(row)):
            if row[j] is None:
                continue
            err = restore_fns[j](row, j)
            if err is not None:
                return err

    return None


def _restore_json_type_fn(wire_type: int) -> RestoreFn:
    if wire_type == WIRE_NULL:
        return _noop_restore

    if wire_type in (WIRE_BOOL0, WIRE_BOOL1):
        return _restore_json_bool

    if wire_type in (WIRE_INT8, WIRE_INT16, WIRE_INT32):
        return _restore_json_int32

    if wire_type == WIRE_INT64:
        return _restore_json_int64

    if wire_type in (WIRE_UINT8, WIRE_UINT16, WIRE_UINT32):
        return _restore_json_uint32

    if wire_type == WIRE_UINT64:
        return _restore_json_uint64

    if wire_type == WIRE_FLOAT32:
        return _restore_json_float32

    if wire_type == WIRE_FLOAT64:
        return _restore_json_float64

    if wire_type == WIRE_DATETIME:
        return _restore_json_datetime

    if wire_type == WIRE_STRING:
        return _restore_json_string

    if wire_type == WIRE_BYTES:
        return _restore_json_bytes

    def _unknown(row: list[Any], idx: int) -> HaveError | None:
        return HaveError(
            "RestoreJsonTypeError",
            f"unknown wire type: 0x{wire_type:02x}",
        )

    return _unknown


def _noop_restore(row: list[Any], idx: int) -> HaveError | None:
    return None


def _restore_json_bool(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, bool):
        return None
    if isinstance(val, str):
        if val in ("true", "TRUE", "1"):
            row[idx] = True
            return None
        if val in ("false", "FALSE", "0"):
            row[idx] = False
            return None
    return HaveError("RestoreJsonTypeError", f"Invalid bool value: {val}")


def _restore_json_int32(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, int) and not isinstance(val, bool):
        row[idx] = int(val) & 0xFFFFFFFF
        if row[idx] >= 0x80000000:
            row[idx] -= 0x100000000
        return None
    if isinstance(val, float):
        row[idx] = int(val)
        return None
    if isinstance(val, str):
        try:
            row[idx] = int(val)
            return None
        except ValueError:
            pass
    return HaveError("RestoreJsonTypeError", f"Invalid int32 value: {val}")


def _restore_json_int64(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, int) and not isinstance(val, bool):
        return None
    if isinstance(val, float):
        row[idx] = int(val)
        return None
    if isinstance(val, str):
        try:
            row[idx] = int(val)
            return None
        except ValueError:
            pass
    return HaveError("RestoreJsonTypeError", f"Invalid int64 value: {val}")


def _restore_json_uint32(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, int) and not isinstance(val, bool):
        row[idx] = val & 0xFFFFFFFF
        return None
    if isinstance(val, float):
        row[idx] = int(val) & 0xFFFFFFFF
        return None
    if isinstance(val, str):
        try:
            row[idx] = int(val) & 0xFFFFFFFF
            return None
        except ValueError:
            pass
    return HaveError("RestoreJsonTypeError", f"Invalid uint32 value: {val}")


def _restore_json_uint64(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, int) and not isinstance(val, bool):
        return None
    if isinstance(val, float):
        row[idx] = int(val)
        return None
    if isinstance(val, str):
        try:
            row[idx] = int(val)
            return None
        except ValueError:
            pass
    return HaveError("RestoreJsonTypeError", f"Invalid uint64 value: {val}")


def _restore_json_float32(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        row[idx] = struct.unpack(">f", struct.pack(">f", float(val)))[0]
        return None
    if isinstance(val, str):
        try:
            f = float(val)
            row[idx] = struct.unpack(">f", struct.pack(">f", f))[0]
            return None
        except ValueError:
            pass
    return HaveError("RestoreJsonTypeError", f"Invalid float32 value: {val}")


def _restore_json_float64(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        row[idx] = float(val)
        return None
    if isinstance(val, str):
        try:
            row[idx] = float(val)
            return None
        except ValueError:
            pass
    return HaveError("RestoreJsonTypeError", f"Invalid float64 value: {val}")


def _restore_json_datetime(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, datetime):
        return None
    if isinstance(val, str):
        dt = _parse_datetime_string(val)
        if dt is not None:
            row[idx] = dt
            return None
    if isinstance(val, (int, float)):
        # nanoseconds since epoch
        row[idx] = datetime.fromtimestamp(val / 1_000_000_000, tz=timezone.utc)
        return None
    return HaveError("RestoreJsonTypeError", f"Invalid datetime value: {val}")


def _restore_json_string(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, str):
        return None
    if isinstance(val, (bytes, bytearray)):
        row[idx] = val.decode("utf-8")
        return None
    return HaveError("RestoreJsonTypeError", f"Invalid string value: {val}")


def _restore_json_bytes(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, (bytes, bytearray)):
        return None
    if isinstance(val, str):
        try:
            row[idx] = base64.b64decode(val)
            return None
        except Exception:
            pass
    return HaveError("RestoreJsonTypeError", f"Invalid bytes value: {val}")


# ---------------------------------------------------------------------------
# Binary protocol v4 parsing
# ---------------------------------------------------------------------------

def _parse_binary_query_result(
    data: bytes, result: QueryResponse
) -> HaveError | None:
    if len(data) < 1:
        return HaveError("BinaryProtocolError", "empty data")

    offset = 0
    version = data[offset]
    offset += 1
    if version != BIN_PROTO_VERSION:
        return HaveError("BinaryProtocolError", "invalid protocol version")

    if offset + 2 > len(data):
        return HaveError("BinaryProtocolError", "failed to read meta count")
    meta_count = struct.unpack_from(">H", data, offset)[0]
    offset += 2

    meta: list[ColumnMeta] = []
    for _ in range(meta_count):
        if offset + 2 > len(data):
            return HaveError("BinaryProtocolError", "failed to read column name length")
        name_len = struct.unpack_from(">H", data, offset)[0]
        offset += 2

        if offset + name_len > len(data):
            return HaveError("BinaryProtocolError", "failed to read column name")
        name = data[offset : offset + name_len].decode("utf-8")
        offset += name_len

        if offset + 2 > len(data):
            return HaveError("BinaryProtocolError", "failed to read dbType length")
        db_type_len = struct.unpack_from(">H", data, offset)[0]
        offset += 2

        if offset + db_type_len > len(data):
            return HaveError("BinaryProtocolError", "failed to read dbType")
        db_type = data[offset : offset + db_type_len].decode("utf-8")
        offset += db_type_len

        if offset + 1 > len(data):
            return HaveError("BinaryProtocolError", "failed to read nullable")
        nullable = data[offset] != 0
        offset += 1

        meta.append(ColumnMeta(name=name, db_type=db_type, wire_type=0, nullable=nullable))

    # Section 2: Row Data
    rows: list[list[Any]] = []
    while True:
        if offset + 4 > len(data):
            return HaveError("BinaryProtocolError", "failed to read row length")
        row_len = struct.unpack_from(">I", data, offset)[0]
        offset += 4

        if row_len == BIN_END_OF_ROWS:
            break

        if offset + row_len > len(data):
            return HaveError("BinaryProtocolError", "failed to read row data")
        row_bytes = data[offset : offset + row_len]
        offset += row_len

        row, err = _parse_binary_row(row_bytes, meta_count)
        if err is not None:
            return err
        rows.append(row)

    # Section 3: Trailer
    if offset + 1 > len(data):
        return HaveError("BinaryProtocolError", "failed to read trailer type")
    trailer_type = data[offset]
    offset += 1

    if trailer_type == BIN_TRAILER_ERROR:
        if offset + 2 > len(data):
            return HaveError("BinaryProtocolError", "failed to read error message length")
        msg_len = struct.unpack_from(">H", data, offset)[0]
        offset += 2
        if offset + msg_len > len(data):
            return HaveError("BinaryProtocolError", "failed to read error message")
        msg = data[offset : offset + msg_len].decode("utf-8")
        return HaveError("ServerStreamError", msg)

    # success trailer
    if offset + 16 > len(data):
        return HaveError("BinaryProtocolError", "failed to read trailer data")
    total_count = struct.unpack_from(">q", data, offset)[0]
    offset += 8
    elapsed_us = struct.unpack_from(">q", data, offset)[0]
    offset += 8

    result.meta = meta
    result.rows = rows
    result.total_count = int(total_count)
    result.elapsed_time_us = int(elapsed_us)

    return None


def _parse_binary_row(
    row_bytes: bytes, column_count: int
) -> tuple[list[Any], HaveError | None]:
    row: list[Any] = [None] * column_count
    offset = 0
    for i in range(column_count):
        if offset >= len(row_bytes):
            return [], HaveError("BinaryProtocolError", "failed to read wire type")
        wire_type = row_bytes[offset]
        offset += 1
        val, new_offset, err = _parse_binary_column(row_bytes, offset, wire_type)
        if err is not None:
            return [], err
        row[i] = val
        offset = new_offset
    return row, None


def _parse_binary_column(
    buf: bytes, offset: int, wire_type: int
) -> tuple[Any, int, HaveError | None]:
    if wire_type == WIRE_NULL:
        return None, offset, None
    if wire_type == WIRE_BOOL0:
        return False, offset, None
    if wire_type == WIRE_BOOL1:
        return True, offset, None

    if wire_type == WIRE_INT8:
        if offset + 1 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read INT8")
        v = struct.unpack_from(">b", buf, offset)[0]
        return int(v), offset + 1, None

    if wire_type == WIRE_INT16:
        if offset + 2 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read INT16")
        v = struct.unpack_from(">h", buf, offset)[0]
        return int(v), offset + 2, None

    if wire_type == WIRE_INT32:
        if offset + 4 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read INT32")
        v = struct.unpack_from(">i", buf, offset)[0]
        return int(v), offset + 4, None

    if wire_type == WIRE_INT64:
        if offset + 8 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read INT64")
        v = struct.unpack_from(">q", buf, offset)[0]
        return int(v), offset + 8, None

    if wire_type == WIRE_UINT8:
        if offset + 1 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read UINT8")
        v = buf[offset]
        return int(v), offset + 1, None

    if wire_type == WIRE_UINT16:
        if offset + 2 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read UINT16")
        v = struct.unpack_from(">H", buf, offset)[0]
        return int(v), offset + 2, None

    if wire_type == WIRE_UINT32:
        if offset + 4 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read UINT32")
        v = struct.unpack_from(">I", buf, offset)[0]
        return int(v), offset + 4, None

    if wire_type == WIRE_UINT64:
        if offset + 8 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read UINT64")
        v = struct.unpack_from(">Q", buf, offset)[0]
        return int(v), offset + 8, None

    if wire_type == WIRE_FLOAT32:
        if offset + 4 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read FLOAT32")
        v = struct.unpack_from(">f", buf, offset)[0]
        return float(v), offset + 4, None

    if wire_type == WIRE_FLOAT64:
        if offset + 8 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read FLOAT64")
        v = struct.unpack_from(">d", buf, offset)[0]
        return float(v), offset + 8, None

    if wire_type == WIRE_DATETIME:
        if offset + 1 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read DATETIME length")
        value_len = buf[offset]
        offset += 1
        if offset + value_len > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read DATETIME string")
        s = buf[offset : offset + value_len].decode("utf-8")
        dt = _parse_datetime_string(s)
        if dt is None:
            return None, offset, HaveError("BinaryProtocolError", f"Invalid DATETIME string: {s}")
        return dt, offset + value_len, None

    if wire_type == WIRE_STRING:
        if offset + 4 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read STRING length")
        value_len = struct.unpack_from(">I", buf, offset)[0]
        offset += 4
        if offset + value_len > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read STRING")
        return buf[offset : offset + value_len].decode("utf-8"), offset + value_len, None

    if wire_type == WIRE_BYTES:
        if offset + 4 > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read BYTES length")
        value_len = struct.unpack_from(">I", buf, offset)[0]
        offset += 4
        if offset + value_len > len(buf):
            return None, offset, HaveError("BinaryProtocolError", "failed to read BYTES")
        return bytes(buf[offset : offset + value_len]), offset + value_len, None

    return (
        None,
        offset,
        HaveError("BinaryProtocolError", f"unknown wire type: 0x{wire_type:02x}"),
    )


# ---------------------------------------------------------------------------
# makeRecords: DB type restoration & Record creation
# ---------------------------------------------------------------------------

def _make_records(
    result: QueryResponse,
) -> tuple[Records | None, HaveError | None]:
    col_map: dict[str, int] = {}
    restore_fns: list[RestoreFn] = []

    for i, col in enumerate(result.meta):
        col_map[col.name] = i
        restore_fns.append(_restore_db_type_fn(col.db_type))

    records: list[Record] = []
    for i, row in enumerate(result.rows):
        for j in range(len(row)):
            if row[j] is None:
                continue
            err = restore_fns[j](row, j)
            if err is not None:
                return None, HaveError(
                    "InvalidType",
                    f"Failed to restore RowIndex {i}, ColumnName {result.meta[j].name}, "
                    f"DB type: {result.meta[j].db_type}, value: {row[j]}, error: {err.message}",
                )
        records.append(Record(col_map, row))

    return (
        Records(col_map, result.meta, records, result.total_count, result.elapsed_time_us),
        None,
    )


def _restore_db_type_fn(db_type: str) -> RestoreFn:
    upper = db_type.upper()

    if upper in ("BOOL", "BOOLEAN"):
        return _restore_db_bool
    if upper in ("INT", "INT2", "INT4", "TINYINT", "SMALLINT", "MEDIUMINT"):
        return _restore_db_int32
    if upper in ("LONG", "INT8", "BIGINT"):
        return _restore_db_int64
    if upper in ("FLOAT", "FLOAT4"):
        return _restore_db_float32
    if upper in ("DOUBLE", "FLOAT8"):
        return _restore_db_float64
    if upper in ("NUMERIC", "DECIMAL"):
        return _restore_db_decimal
    if upper in ("VARCHAR", "CHAR", "BPCHAR", "CHARACTER", "TEXT"):
        return _restore_db_string
    if upper in ("TIMESTAMP", "TIMESTAMPTZ", "DATE", "DATETIME"):
        return _restore_db_timestamp
    if upper == "BYTEA":
        return _restore_db_bytea

    # default: as-is
    return _noop_restore


def _restore_db_bool(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, bool):
        return None
    if isinstance(val, str):
        lower = val.lower()
        if lower in ("true", "1"):
            row[idx] = True
            return None
        if lower in ("false", "0"):
            row[idx] = False
            return None
    return HaveError("InvalidType", f"Invalid bool value: {val}")


def _restore_db_int32(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, int) and not isinstance(val, bool):
        return None
    if isinstance(val, float):
        row[idx] = int(val)
        return None
    if isinstance(val, str):
        try:
            row[idx] = int(val)
            return None
        except ValueError:
            pass
    return HaveError("InvalidType", f"Invalid int32 value: {val}")


def _restore_db_int64(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, int) and not isinstance(val, bool):
        return None
    if isinstance(val, float):
        row[idx] = int(val)
        return None
    if isinstance(val, str):
        try:
            row[idx] = int(val)
            return None
        except ValueError:
            pass
    return HaveError("InvalidType", f"Invalid int64 value: {val}")


def _restore_db_float32(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, float):
        row[idx] = struct.unpack(">f", struct.pack(">f", val))[0]
        return None
    if isinstance(val, int) and not isinstance(val, bool):
        row[idx] = struct.unpack(">f", struct.pack(">f", float(val)))[0]
        return None
    if isinstance(val, str):
        try:
            f = float(val)
            row[idx] = struct.unpack(">f", struct.pack(">f", f))[0]
            return None
        except ValueError:
            pass
    return HaveError("InvalidType", f"Invalid float32 value: {val}")


def _restore_db_float64(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, float):
        return None
    if isinstance(val, int) and not isinstance(val, bool):
        row[idx] = float(val)
        return None
    if isinstance(val, str):
        try:
            row[idx] = float(val)
            return None
        except ValueError:
            pass
    return HaveError("InvalidType", f"Invalid float64 value: {val}")


def _restore_db_decimal(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, Decimal):
        return None
    if isinstance(val, str):
        try:
            row[idx] = Decimal(val)
            return None
        except InvalidOperation:
            pass
    if isinstance(val, (bytes, bytearray)):
        try:
            row[idx] = Decimal(val.decode("utf-8"))
            return None
        except (InvalidOperation, UnicodeDecodeError):
            pass
    return HaveError("InvalidType", f"Invalid decimal value: {val}")


def _restore_db_string(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, str):
        return None
    if isinstance(val, (bytes, bytearray)):
        row[idx] = val.decode("utf-8")
        return None
    return HaveError("InvalidType", f"Invalid varchar value: {val}")


def _restore_db_timestamp(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, datetime):
        return None
    if isinstance(val, int):
        # nanoseconds since epoch
        row[idx] = datetime.fromtimestamp(val / 1_000_000_000, tz=timezone.utc)
        return None
    if isinstance(val, str):
        dt = _parse_datetime_string(val)
        if dt is not None:
            row[idx] = dt
            return None
    return HaveError("InvalidType", f"Invalid timestamp value: {val}")


def _restore_db_bytea(row: list[Any], idx: int) -> HaveError | None:
    val = row[idx]
    if isinstance(val, (bytes, bytearray)):
        return None
    if isinstance(val, str):
        try:
            row[idx] = base64.b64decode(val)
            return None
        except Exception:
            pass
    return HaveError("InvalidType", f"Invalid bytea value: {val}")


# ---------------------------------------------------------------------------
# Datetime string parsing helper
# ---------------------------------------------------------------------------

def _parse_datetime_string(s: str) -> datetime | None:
    """Parse an RFC3339 / ISO8601 datetime string."""
    # Python's fromisoformat handles most RFC3339 formats in 3.11+
    try:
        return datetime.fromisoformat(s)
    except (ValueError, TypeError):
        pass
    # Try replacing 'Z' with '+00:00'
    if s.endswith("Z"):
        try:
            return datetime.fromisoformat(s[:-1] + "+00:00")
        except (ValueError, TypeError):
            pass
    return None
