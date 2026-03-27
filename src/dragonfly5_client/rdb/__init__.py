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

"""Dragonfly5 RDB クライアント。

クエリ・実行は `RdbClient`。トランザクションは `TxClient`。
クラスタ初期化は `init` / `init_with_yaml_file`、終了時は `close`。
"""

from .client import (
    RdbClient,
    close,
    init,
    init_with_yaml_file,
)
from .client_tx import TxClient
from .types import (
    ColumnMeta,
    ExecuteResult,
    HaveError,
    NodeEntry,
    Params,
    QueryOptions,
    Record,
    Records,
    TxInfo,
    VALUE_TYPE_AS_IS,
    VALUE_TYPE_BOOL,
    VALUE_TYPE_BYTES,
    VALUE_TYPE_DATE,
    VALUE_TYPE_DATETIME,
    VALUE_TYPE_DECIMAL,
    VALUE_TYPE_DOUBLE,
    VALUE_TYPE_FLOAT,
    VALUE_TYPE_INT,
    VALUE_TYPE_LONG,
    VALUE_TYPE_NULL,
    VALUE_TYPE_STRING,
    ISOLATION_READ_COMMITTED,
    ISOLATION_READ_UNCOMMITTED,
    ISOLATION_REPEATABLE_READ,
    ISOLATION_SERIALIZABLE,
)

__all__ = [
    "init",
    "init_with_yaml_file",
    "close",
    "RdbClient",
    "TxClient",
    "NodeEntry",
    "Params",
    "QueryOptions",
    "ExecuteResult",
    "TxInfo",
    "HaveError",
    "ColumnMeta",
    "Record",
    "Records",
    "VALUE_TYPE_NULL",
    "VALUE_TYPE_BOOL",
    "VALUE_TYPE_INT",
    "VALUE_TYPE_LONG",
    "VALUE_TYPE_FLOAT",
    "VALUE_TYPE_DOUBLE",
    "VALUE_TYPE_DECIMAL",
    "VALUE_TYPE_DATE",
    "VALUE_TYPE_DATETIME",
    "VALUE_TYPE_STRING",
    "VALUE_TYPE_BYTES",
    "VALUE_TYPE_AS_IS",
    "ISOLATION_READ_UNCOMMITTED",
    "ISOLATION_READ_COMMITTED",
    "ISOLATION_REPEATABLE_READ",
    "ISOLATION_SERIALIZABLE",
]
