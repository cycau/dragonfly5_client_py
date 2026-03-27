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

import json
import logging
from typing import Any

from nanoid import generate as nanoid_generate

from .client import get_default_database, get_executor
from .parse_query_result import parse_query_result
from .types import (
    ALPHA_NUM,
    EndpointType,
    ExecuteResult,
    HaveError,
    Params,
    QueryOptions,
    Records,
    TxInfo,
    HEADER_DB_NAME,
    HEADER_TX_ID,
)

logger = logging.getLogger("dragonfly5_client")


def _generate_trace_id() -> str:
    return "d5" + nanoid_generate(ALPHA_NUM, 10)


class TxClient:
    """Dragonfly5 RDB transactional client."""

    def __init__(
        self,
        db_name: str,
        node_idx: int,
        org_tx_id: str,
        trace_id: str,
    ) -> None:
        self._db_name = db_name
        self._node_idx = node_idx
        self._org_tx_id = org_tx_id
        self._trace_id = trace_id
        self._is_closed = False

    @staticmethod
    async def create_default() -> tuple[TxClient | None, HaveError | None]:
        return await TxClient.create()

    @staticmethod
    async def create(
        database_name: str = "",
        isolation_level: str = "",
        max_tx_timeout_sec: int = 0,
        trace_id: str = "",
    ) -> tuple[TxClient | None, HaveError | None]:
        db_name = database_name or get_default_database()
        tid = trace_id or _generate_trace_id()

        tx_id, node_idx, have_error = await _begin_tx(
            tid, db_name, isolation_level, max_tx_timeout_sec,
        )
        if have_error is not None:
            return None, have_error

        return TxClient(db_name, node_idx, tx_id, tid), None

    @staticmethod
    def restore(tx_id: str) -> tuple[TxClient | None, Exception | None]:
        parts = tx_id.split(".")
        if len(parts) != 3:
            return None, ValueError("invalid txId format")
        try:
            node_idx = int(parts[1])
        except ValueError:
            return None, ValueError("invalid node index in txId")

        executor = get_executor()
        if node_idx < 0 or node_idx >= len(executor.candidates):
            return None, ValueError("invalid node index in txId")

        return TxClient("", node_idx, parts[0], parts[2]), None

    def get_tx_id(self) -> str:
        return f"{self._org_tx_id}.{self._node_idx}.{self._trace_id}"

    async def query(
        self,
        sql: str,
        params: Params | None,
        opts: QueryOptions | None = None,
    ) -> tuple[Records | None, HaveError | None]:
        if self._is_closed:
            return None, HaveError("TxClosedError", "Transaction is already closed")

        headers: dict[str, str] = {
            HEADER_TX_ID: self._org_tx_id,
        }
        param_values = params.to_list() if params else []
        body: dict[str, Any] = {
            "sql": sql,
            "params": param_values,
        }
        timeout_sec = 0
        if opts is not None:
            if opts.offset_rows > 0:
                body["offsetRows"] = opts.offset_rows
            if opts.limit_rows > 0:
                body["limitRows"] = opts.limit_rows
            timeout_sec = opts.timeout_sec

        executor = get_executor()
        resp, have_error = await executor.request_target_node(
            self._trace_id, self._node_idx,
            EndpointType.TX_QUERY, "POST", headers, body, timeout_sec, 2,
        )
        if have_error is not None:
            return None, have_error

        return parse_query_result(resp)

    async def execute(
        self,
        sql: str,
        params: Params | None,
    ) -> tuple[ExecuteResult | None, HaveError | None]:
        if self._is_closed:
            return None, HaveError("TxClosedError", "Transaction is already closed")

        headers: dict[str, str] = {
            HEADER_TX_ID: self._org_tx_id,
        }
        param_values = params.to_list() if params else []
        body: dict[str, Any] = {
            "sql": sql,
            "params": param_values,
        }

        executor = get_executor()
        resp, have_error = await executor.request_target_node(
            self._trace_id, self._node_idx,
            EndpointType.TX_EXECUTE, "POST", headers, body, 0, 2,
        )
        if have_error is not None:
            return None, have_error

        try:
            result = json.loads(resp.body)
            return (
                ExecuteResult(
                    effected_rows=result.get("effectedRows", 0),
                    elapsed_time_us=result.get("elapsedTimeUs", 0),
                ),
                None,
            )
        except Exception as e:
            return None, HaveError("ResponseBodyJSONDecodeError", str(e))

    async def commit(self) -> HaveError | None:
        if self._is_closed:
            return HaveError("TxClosedError", "Transaction is already closed")

        headers: dict[str, str] = {
            HEADER_TX_ID: self._org_tx_id,
        }

        executor = get_executor()
        _, have_error = await executor.request_target_node(
            self._trace_id, self._node_idx,
            EndpointType.TX_COMMIT, "PUT", headers, None, 0, 2,
        )
        if have_error is None:
            self._is_closed = True
        return have_error

    async def rollback(self) -> HaveError | None:
        if self._is_closed:
            return HaveError("TxClosedError", "Transaction is already closed")

        headers: dict[str, str] = {
            HEADER_TX_ID: self._org_tx_id,
        }

        executor = get_executor()
        _, have_error = await executor.request_target_node(
            self._trace_id, self._node_idx,
            EndpointType.TX_ROLLBACK, "PUT", headers, None, 0, 2,
        )
        if have_error is None:
            self._is_closed = True
        return have_error

    _MAX_PARAMS_PER_CHUNK = 20_000

    async def bulk_insert(
        self,
        table_name: str,
        column_names: list[str],
        records: list[Params],
    ) -> tuple[ExecuteResult | None, HaveError | None]:
        if self._is_closed:
            return None, HaveError("TxClosedError", "Transaction is already closed")
        if not column_names:
            return None, HaveError("InvalidArgument", "column_names must not be empty")
        if not records:
            return None, HaveError("InvalidArgument", "records must not be empty")

        col_count = len(column_names)

        # Validate all records have correct param count
        for i, rec in enumerate(records):
            if len(rec.data) != col_count:
                return None, HaveError(
                    "InvalidArgument",
                    f"record[{i}] has {len(rec.data)} params, expected {col_count}",
                )

        # Build SQL prefix and row placeholder once
        sql_prefix = f"INSERT INTO {table_name} ({', '.join(column_names)}) VALUES "
        row_placeholder = "(" + ", ".join("?" for _ in range(col_count)) + ")"

        # Chunk size
        rows_per_chunk = max(1, self._MAX_PARAMS_PER_CHUNK // col_count)

        total_effected = 0
        total_elapsed = 0

        total_records = len(records)
        logger.info("### %s BulkInsert: totalRecords=%d", self._trace_id, total_records)
        for offset in range(0, total_records, rows_per_chunk):
            chunk = records[offset : offset + rows_per_chunk]

            # Build SQL
            sql = sql_prefix + ", ".join(row_placeholder for _ in chunk)
            all_params: list[dict[str, Any]] = []
            for rec in chunk:
                all_params.extend(rec.to_list())

            result, have_error = await self._execute_chunk(sql, all_params)
            if have_error is not None:
                return None, have_error

            total_effected += result.effected_rows
            total_elapsed += result.elapsed_time_us

            logger.info(
                "### %s BulkInsert in progress: effectedRows=%d, elapsedTimeMs=%d",
                self._trace_id, total_effected, total_elapsed // 1000,
            )

        return ExecuteResult(effected_rows=total_effected, elapsed_time_us=total_elapsed), None

    async def _execute_chunk(
        self,
        sql: str,
        params: list[dict[str, Any]],
    ) -> tuple[ExecuteResult, HaveError | None]:
        headers: dict[str, str] = {
            HEADER_TX_ID: self._org_tx_id,
        }
        body: dict[str, Any] = {
            "sql": sql,
            "params": params,
        }

        executor = get_executor()
        resp, have_error = await executor.request_target_node(
            self._trace_id, self._node_idx,
            EndpointType.TX_EXECUTE, "POST", headers, body, 0, 2,
        )
        if have_error is not None:
            return ExecuteResult(), have_error

        try:
            result = json.loads(resp.body)
            return (
                ExecuteResult(
                    effected_rows=result.get("effectedRows", 0),
                    elapsed_time_us=result.get("elapsedTimeUs", 0),
                ),
                None,
            )
        except Exception as e:
            return ExecuteResult(), HaveError("ResponseBodyJSONDecodeError", str(e))

    async def close(self) -> HaveError | None:
        if self._is_closed:
            return None

        headers: dict[str, str] = {
            HEADER_TX_ID: self._org_tx_id,
        }

        executor = get_executor()
        _, have_error = await executor.request_target_node(
            self._trace_id, self._node_idx,
            EndpointType.TX_ROLLBACK, "PUT", headers, None, 0, 3,
        )
        if have_error is None:
            self._is_closed = True
        else:
            logger.error(
                "### TxClient Close Error: traceId=%s, txId=%s, nodeIdx=%d, error=%s",
                self._trace_id, self._org_tx_id, self._node_idx, have_error,
            )
        return have_error


async def _begin_tx(
    trace_id: str,
    database_name: str,
    isolation_level: str,
    max_tx_timeout_sec: int,
) -> tuple[str, int, HaveError | None]:
    executor = get_executor()

    try:
        await executor.acquire_tar()
    except Exception as e:
        return "", -1, HaveError("TxConcurrencyAcquireError", str(e))

    try:
        headers: dict[str, str] = {
            HEADER_DB_NAME: database_name,
        }
        body: dict[str, Any] = {}
        if isolation_level:
            body["isolationLevel"] = isolation_level
        if max_tx_timeout_sec > 0:
            body["maxTxTimeoutSec"] = max_tx_timeout_sec

        resp, have_error = await executor.request(
            trace_id, database_name,
            EndpointType.TX_BEGIN, "POST", headers, body, 0, 2,
        )
        if have_error is not None:
            return "", -1, have_error

        try:
            result = json.loads(resp.body)
            tx_id = result.get("txId", "")
            return tx_id, resp.node_idx, None
        except Exception as e:
            return "", -1, HaveError("ResponseBodyJSONDecodeError", str(e))
    finally:
        executor.release_tar()
