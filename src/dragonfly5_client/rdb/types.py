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
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any


# --- Value types for query/execute parameters ---

VALUE_TYPE_NULL = "NULL"
VALUE_TYPE_BOOL = "BOOL"
VALUE_TYPE_INT = "INT"
VALUE_TYPE_LONG = "LONG"
VALUE_TYPE_FLOAT = "FLOAT"
VALUE_TYPE_DOUBLE = "DOUBLE"
VALUE_TYPE_DECIMAL = "DECIMAL"
VALUE_TYPE_DATE = "DATE"
VALUE_TYPE_DATETIME = "DATETIME"
VALUE_TYPE_STRING = "STRING"
VALUE_TYPE_BYTES = "BYTES"
VALUE_TYPE_AS_IS = "AS_IS"


@dataclass
class ParamValue:
    value: Any
    type: str


class Params:
    """Query/execute parameter builder (fluent API)."""

    def __init__(self) -> None:
        self.data: list[ParamValue] = []

    def add(self, val: Any, val_type: str) -> "Params":
        if val is None:
            self.data.append(ParamValue(value=None, type=VALUE_TYPE_NULL))
            return self

        if val_type == VALUE_TYPE_DECIMAL:
            self.data.append(ParamValue(value=str(val), type=VALUE_TYPE_STRING))
            return self

        if val_type == VALUE_TYPE_BYTES:
            if isinstance(val, (bytes, bytearray, memoryview)):
                encoded = base64.b64encode(bytes(val)).decode("ascii")
                self.data.append(ParamValue(value=encoded, type=VALUE_TYPE_BYTES))
                return self

        self.data.append(ParamValue(value=val, type=val_type))
        return self

    def to_list(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for p in self.data:
            if p.value is None:
                result.append({"value": None, "type": p.type})
            else:
                result.append({"value": p.value, "type": p.type})
        return result


# --- Query options ---

@dataclass
class QueryOptions:
    offset_rows: int = 0
    limit_rows: int = 0
    timeout_sec: int = 0


# --- Execute result ---

@dataclass
class ExecuteResult:
    effected_rows: int = 0
    elapsed_time_us: int = 0


# --- Transaction info ---

@dataclass
class TxInfo:
    tx_id: str = ""
    node_id: str = ""
    expires_at: str = ""


# --- Isolation levels ---

ISOLATION_READ_UNCOMMITTED = "READ_UNCOMMITTED"
ISOLATION_READ_COMMITTED = "READ_COMMITTED"
ISOLATION_REPEATABLE_READ = "REPEATABLE_READ"
ISOLATION_SERIALIZABLE = "SERIALIZABLE"


# --- Endpoint types ---

class EndpointType(IntEnum):
    QUERY = 0
    EXECUTE = 1
    TX_BEGIN = 2
    TX_QUERY = 3
    TX_EXECUTE = 4
    TX_COMMIT = 5
    TX_ROLLBACK = 6
    OTHER = 7


def get_endpoint_path(ep: EndpointType) -> str:
    _map = {
        EndpointType.QUERY: "/query",
        EndpointType.EXECUTE: "/execute",
        EndpointType.TX_BEGIN: "/tx/begin",
        EndpointType.TX_QUERY: "/tx/query",
        EndpointType.TX_EXECUTE: "/tx/execute",
        EndpointType.TX_COMMIT: "/tx/commit",
        EndpointType.TX_ROLLBACK: "/tx/rollback",
    }
    return _map.get(ep, "/other")


# --- HTTP header constants ---

HEADER_SECRET_KEY = "_cy_SecretKey"
HEADER_DB_NAME = "_cy_DbName"
HEADER_TX_ID = "_cy_TxID"
HEADER_REDIRECT_COUNT = "_cy_RdCount"
HEADER_TIMEOUT_SEC = "_cy_TimeoutSec"


# --- Client config (YAML) ---

@dataclass
class NodeEntry:
    base_url: str = ""
    secret_key: str = ""


@dataclass
class ClientConfig:
    max_concurrency: int = 0
    default_secret_key: str = ""
    default_database: str = ""
    cluster_nodes: list[NodeEntry] = field(default_factory=list)


# --- Datasource / Node info ---

@dataclass
class DatasourceInfo:
    datasource_id: str = ""
    database_name: str = ""
    active: bool = False
    max_conns: int = 0
    max_write_conns: int = 0
    min_write_conns: int = 0


@dataclass
class NodeInfo:
    base_url: str = ""
    secret_key: str = ""
    node_id: str = ""
    status: str = ""
    max_http_queue: int = 0
    check_time: str = ""
    datasources: list[DatasourceInfo] = field(default_factory=list)
    next_check_at: float = 0.0  # epoch seconds


# --- Response result ---

@dataclass
class ResponseResult:
    status_code: int = -1
    node_idx: int = -1
    content_type: str = ""
    body: bytes = b""


# --- Error ---

class HaveError:
    __slots__ = ("err_code", "message")

    def __init__(self, err_code: str, message: str) -> None:
        self.err_code = err_code
        self.message = message

    def __repr__(self) -> str:
        return f"HaveError(err_code={self.err_code!r}, message={self.message!r})"


# --- Wire type constants for binary stream ---

WIRE_NULL = 0x00
WIRE_BOOL1 = 0x01
WIRE_BOOL0 = 0x02
WIRE_INT8 = 0x03
WIRE_INT16 = 0x04
WIRE_INT32 = 0x05
WIRE_INT64 = 0x06
WIRE_UINT8 = 0x07
WIRE_UINT16 = 0x08
WIRE_UINT32 = 0x09
WIRE_UINT64 = 0x0A
WIRE_FLOAT32 = 0x0B
WIRE_FLOAT64 = 0x0C
WIRE_DATETIME = 0x0D
WIRE_STRING = 0x0E
WIRE_BYTES = 0x0F

BIN_PROTO_VERSION = 0x04
BIN_END_OF_ROWS = 0x00000000
BIN_TRAILER_ERROR = 0x01


@dataclass
class ColumnMeta:
    name: str = ""
    db_type: str = ""
    wire_type: int = 0
    nullable: bool = False


@dataclass
class QueryResponse:
    meta: list[ColumnMeta] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)
    total_count: int = 0
    elapsed_time_us: int = 0


# --- Record / Records ---

class Record:
    __slots__ = ("_col_map", "_data")

    def __init__(self, col_map: dict[str, int], data: list[Any]) -> None:
        self._col_map = col_map
        self._data = data

    def get(self, column_name: str) -> Any:
        idx = self._col_map.get(column_name)
        if idx is None:
            raise KeyError(f"Column name {column_name} not exist")
        return self._data[idx]

    def get_by_idx(self, idx: int) -> Any:
        return self._data[idx]


class Records:
    __slots__ = ("col_map", "meta", "rows", "total_count", "elapsed_time_us")

    def __init__(
        self,
        col_map: dict[str, int],
        meta: list[ColumnMeta],
        rows: list[Record],
        total_count: int,
        elapsed_time_us: int,
    ) -> None:
        self.col_map = col_map
        self.meta = meta
        self.rows = rows
        self.total_count = total_count
        self.elapsed_time_us = elapsed_time_us

    def get(self, row_index: int) -> Record | None:
        if row_index < 0 or row_index >= len(self.rows):
            return None
        return self.rows[row_index]

    def size(self) -> int:
        return len(self.rows)


ALPHA_NUM = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
