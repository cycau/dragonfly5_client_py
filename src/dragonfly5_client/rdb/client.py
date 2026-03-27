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

import yaml
from nanoid import generate as nanoid_generate

from .parse_query_result import parse_query_result
from .switcher import Switcher
from .types import (
    ALPHA_NUM,
    ClientConfig,
    EndpointType,
    ExecuteResult,
    HaveError,
    NodeEntry,
    Params,
    QueryOptions,
    Records,
    HEADER_DB_NAME,
)

logger = logging.getLogger("dragonfly5_client")

_executor = Switcher()
_DEFAULT_DATABASE = ""


def get_executor() -> Switcher:
    return _executor


def get_default_database() -> str:
    return _DEFAULT_DATABASE


async def init(
    nodes: list[NodeEntry],
    def_database: str,
    max_concurrency: int,
) -> None:
    global _DEFAULT_DATABASE

    if len(nodes) < 1:
        raise RuntimeError("No cluster nodes configured.")

    max_concurrency = max(10, max_concurrency)

    logger.info("### [Init] maxConcurrency: %d", max_concurrency)
    logger.info("### [Init] entries: %s", nodes)

    default_database = await _executor.init(nodes, max_concurrency, len(nodes))
    if not default_database:
        raise RuntimeError("Failed to get datasource info from cluster nodes.")

    _DEFAULT_DATABASE = def_database or default_database
    logger.info("### [Init] defaultDatabase: %s", _DEFAULT_DATABASE)


async def init_with_yaml_file(file_path: str) -> None:
    with open(file_path, "r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    config = ClientConfig(
        max_concurrency=raw.get("maxConcurrency", 0),
        default_secret_key=raw.get("defaultSecretKey", ""),
        default_database=raw.get("defaultDatabase", ""),
    )
    raw_nodes = raw.get("clusterNodes") or []
    for rn in raw_nodes:
        sk = rn.get("secretKey", "") or config.default_secret_key
        config.cluster_nodes.append(
            NodeEntry(
                base_url=rn.get("baseUrl", ""),
                secret_key=sk,
            )
        )

    await init(config.cluster_nodes, config.default_database, config.max_concurrency)


async def close() -> None:
    """Close the underlying HTTP session. Call at application shutdown."""
    await _executor.close()


def _generate_trace_id() -> str:
    return "d5" + nanoid_generate(ALPHA_NUM, 10)


class RdbClient:
    """Dragonfly5 RDB client for Query and Execute."""

    def __init__(self, database_name: str = "", trace_id: str = "") -> None:
        self._db_name = database_name or _DEFAULT_DATABASE
        self._trace_id = trace_id or _generate_trace_id()

    @staticmethod
    def get_default() -> RdbClient:
        return RdbClient()

    @staticmethod
    def get(database_name: str = "", trace_id: str = "") -> RdbClient:
        return RdbClient(database_name, trace_id)

    async def query(
        self,
        sql: str,
        params: Params | None,
        opts: QueryOptions | None = None,
    ) -> tuple[Records | None, HaveError | None]:
        headers: dict[str, str] = {
            HEADER_DB_NAME: self._db_name,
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

        resp, have_error = await _executor.request(
            self._trace_id, self._db_name,
            EndpointType.QUERY, "POST", headers, body, timeout_sec, 2,
        )
        if have_error is not None:
            return None, have_error

        return parse_query_result(resp)

    async def execute(
        self,
        sql: str,
        params: Params | None,
    ) -> tuple[ExecuteResult | None, HaveError | None]:
        headers: dict[str, str] = {
            HEADER_DB_NAME: self._db_name,
        }
        param_values = params.to_list() if params else []
        body: dict[str, Any] = {
            "sql": sql,
            "params": param_values,
        }

        resp, have_error = await _executor.request(
            self._trace_id, self._db_name,
            EndpointType.EXECUTE, "POST", headers, body, 0, 2,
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
