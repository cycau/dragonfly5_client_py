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

import asyncio
import json
import logging
import random
import time
from typing import Any

import aiohttp

from .types import (
    DatasourceInfo,
    EndpointType,
    HaveError,
    NodeEntry,
    NodeInfo,
    ResponseResult,
    get_endpoint_path,
    HEADER_SECRET_KEY,
    HEADER_REDIRECT_COUNT,
    HEADER_TIMEOUT_SEC,
)

logger = logging.getLogger("dragonfly5_client")


class Switcher:
    """Node selector, HTTP requester, health checker, retry & redirect handler."""

    def __init__(self) -> None:
        self.candidates: list[NodeInfo] = []
        self._max_semaphore: asyncio.Semaphore | None = None
        self._tar_semaphore: asyncio.Semaphore | None = None
        self._session: aiohttp.ClientSession | None = None

    async def init(
        self,
        entries: list[NodeEntry],
        max_concurrency: int,
        hosts: int,
    ) -> str:
        per_host = max(1, max_concurrency // hosts)

        connector = aiohttp.TCPConnector(
            limit=max_concurrency,
            limit_per_host=per_host,
            keepalive_timeout=60,
            enable_cleanup_closed=True,
        )
        timeout = aiohttp.ClientTimeout(total=999)
        self._session = aiohttp.ClientSession(connector=connector, timeout=timeout)

        self.candidates = []
        for entry in entries:
            self.candidates.append(
                NodeInfo(
                    base_url=entry.base_url,
                    secret_key=entry.secret_key,
                    next_check_at=0.0,
                )
            )

        self._max_semaphore = asyncio.Semaphore(max_concurrency * 8 // 10)
        self._tar_semaphore = asyncio.Semaphore(max_concurrency * 2 // 10)

        default_database = await self._sync_all_node_info()
        return default_database

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None

    # ------------------------------------------------------------------
    # Concurrency control
    # ------------------------------------------------------------------

    async def acquire_tar(self) -> None:
        assert self._tar_semaphore is not None
        await self._tar_semaphore.acquire()

    def release_tar(self) -> None:
        assert self._tar_semaphore is not None
        self._tar_semaphore.release()

    # ------------------------------------------------------------------
    # request (auto node selection, retry, redirect)
    # ------------------------------------------------------------------

    async def request(
        self,
        trace_id: str,
        db_name: str,
        endpoint: EndpointType,
        method: str,
        headers: dict[str, str],
        body: dict[str, Any] | None,
        timeout_sec: int,
        retry_count: int,
    ) -> tuple[ResponseResult, HaveError | None]:
        assert self._max_semaphore is not None
        await self._max_semaphore.acquire()

        node_idx, select_err = self._select_node(trace_id, db_name, endpoint)
        if select_err is not None:
            self._max_semaphore.release()
            return ResponseResult(status_code=-1, node_idx=-1), select_err

        node = self.candidates[node_idx]
        resp, have_error = await self._request_http(
            trace_id, node_idx, node.base_url, node.secret_key,
            endpoint, method, headers, body, timeout_sec, 2,
        )
        self._max_semaphore.release()

        if resp.status_code == 200:
            return resp, None

        actual_node = self.candidates[resp.node_idx]
        now = time.time()

        if resp.status_code == 999:
            actual_node.status = have_error.err_code if have_error else "NETWORK_ERROR"
            actual_node.next_check_at = now + 15
        elif resp.status_code == 429:
            actual_node.status = have_error.err_code if have_error else "HTTP_429"
            actual_node.next_check_at = now + 5
        elif resp.status_code == 503:
            actual_node.next_check_at = now + 1
            for ds in actual_node.datasources:
                if ds.database_name == db_name:
                    ds.active = False
        else:
            return resp, have_error

        retry_count -= 1
        if retry_count < 0:
            logger.warning(
                "### %s Retry node: %d, endpoint: %d, retry exceeded, previous error: %s",
                trace_id, node_idx, endpoint, have_error,
            )
            return resp, have_error

        await asyncio.sleep(0.3)
        logger.info(
            "### %s Retry node: %d, endpoint: %d, retryCounter: %d, previous error: %s",
            trace_id, node_idx, endpoint, retry_count, have_error,
        )
        return await self.request(
            trace_id, db_name, endpoint, method, headers, body, timeout_sec, retry_count,
        )

    # ------------------------------------------------------------------
    # request_target_node (fixed node, used by TxClient)
    # ------------------------------------------------------------------

    async def request_target_node(
        self,
        trace_id: str,
        node_idx: int,
        endpoint: EndpointType,
        method: str,
        headers: dict[str, str],
        body: dict[str, Any] | None,
        timeout_sec: int,
        retry_count: int,
    ) -> tuple[ResponseResult, HaveError | None]:
        node = self.candidates[node_idx]
        resp, have_error = await self._request_http(
            trace_id, node_idx, node.base_url, node.secret_key,
            endpoint, method, headers, body, timeout_sec, 0,
        )

        if resp.status_code == 200:
            return resp, None

        # retry only on network error
        if resp.status_code != 999:
            return resp, have_error

        retry_count -= 1
        if retry_count == 2:
            wait_ms = 0.5
        elif retry_count == 1:
            wait_ms = 0.5
        elif retry_count == 0:
            wait_ms = 2.5
        else:
            return resp, have_error

        await asyncio.sleep(wait_ms)
        logger.info(
            "### %s Retry target node: %d, endpoint: %d, retryCounter: %d, previous error: %s",
            trace_id, node_idx, endpoint, retry_count, have_error,
        )
        return await self.request_target_node(
            trace_id, node_idx, endpoint, method, headers, body, timeout_sec, retry_count,
        )

    # ------------------------------------------------------------------
    # _request_http (single HTTP call with redirect support)
    # ------------------------------------------------------------------

    async def _request_http(
        self,
        trace_id: str,
        node_idx: int,
        base_url: str,
        secret_key: str,
        endpoint: EndpointType,
        method: str,
        headers: dict[str, str],
        body: dict[str, Any] | None,
        timeout_sec: int,
        redirect_count: int,
    ) -> tuple[ResponseResult, HaveError | None]:
        assert self._session is not None

        url = base_url + "/rdb" + get_endpoint_path(endpoint)

        req_headers = {
            "Content-Type": "application/json; charset=utf-8",
            "X-Trace-Id": trace_id,
            HEADER_SECRET_KEY: secret_key,
            HEADER_REDIRECT_COUNT: str(redirect_count),
            HEADER_TIMEOUT_SEC: str(timeout_sec),
        }
        req_headers.update(headers)

        body_bytes: bytes | None = None
        if body is not None:
            body_bytes = json.dumps(body, default=_json_serial).encode("utf-8")

        try:
            async with self._session.request(
                method, url,
                headers=req_headers,
                data=body_bytes,
                allow_redirects=False,
            ) as resp:
                resp_body = await resp.read()
                status_code = resp.status

                if status_code == 200:
                    return (
                        ResponseResult(
                            status_code=status_code,
                            node_idx=node_idx,
                            content_type=resp.headers.get("Content-Type", ""),
                            body=resp_body,
                        ),
                        None,
                    )

                if status_code != 307:
                    # Non-redirect error
                    try:
                        parsed = json.loads(resp_body)
                        err_code = parsed.get("errcode", "") or f"HTTP_{status_code}"
                        message = parsed.get("message", "") or resp_body.decode("utf-8", errors="replace")
                    except Exception:
                        err_code = f"HTTP_{status_code}"
                        message = resp_body.decode("utf-8", errors="replace")

                    return (
                        ResponseResult(status_code=status_code, node_idx=node_idx, body=resp_body),
                        HaveError(err_code, message),
                    )

                # Handle redirect (307)
                redirect_count -= 1
                if redirect_count == 1:
                    await asyncio.sleep(0.3)
                elif redirect_count == 0:
                    await asyncio.sleep(0.9)
                else:
                    return (
                        ResponseResult(status_code=-1, node_idx=node_idx, body=resp_body),
                        HaveError("RedirectCountExceeded", "Redirect count exceeded."),
                    )

                redirect_node_id = resp.headers.get("Location", "")
                if not redirect_node_id:
                    return (
                        ResponseResult(status_code=-1, node_idx=node_idx, body=resp_body),
                        HaveError("RedirectLocationEmpty", "Redirect location is empty."),
                    )

                # Find redirect target
                target_idx = self._find_node_by_id(redirect_node_id)
                if target_idx < 0:
                    logger.info("### %s redirect node not found, sync all nodes and try again", trace_id)
                    await self._sync_all_node_info()
                    target_idx = self._find_node_by_id(redirect_node_id)

                if target_idx < 0:
                    return (
                        ResponseResult(status_code=-1, node_idx=node_idx, body=resp_body),
                        HaveError(
                            "RedirectNodeNotFound",
                            f"Redirect node id not found. Node[{redirect_node_id}]",
                        ),
                    )

                logger.info(
                    "### %s Redirect to node %d from %d, redirectCounter: %d",
                    trace_id, target_idx, node_idx, redirect_count,
                )
                redirect_node = self.candidates[target_idx]
                return await self._request_http(
                    trace_id, target_idx, redirect_node.base_url, redirect_node.secret_key,
                    endpoint, method, headers, body, timeout_sec, redirect_count,
                )

        except aiohttp.ClientError as e:
            return (
                ResponseResult(status_code=999, node_idx=node_idx),
                HaveError("NETWORK_ERROR", str(e)),
            )
        except asyncio.TimeoutError:
            return (
                ResponseResult(status_code=999, node_idx=node_idx),
                HaveError("NETWORK_ERROR", "request timeout"),
            )
        except OSError as e:
            return (
                ResponseResult(status_code=999, node_idx=node_idx),
                HaveError("NETWORK_ERROR", str(e)),
            )
        except Exception as e:
            return (
                ResponseResult(status_code=-1, node_idx=node_idx),
                HaveError("HTTPRequestError", str(e)),
            )

    # ------------------------------------------------------------------
    # Node selection (weighted random)
    # ------------------------------------------------------------------

    def _select_node(
        self, trace_id: str, db_name: str, endpoint: EndpointType
    ) -> tuple[int, HaveError | None]:
        node_idx, problematic_nodes, err = self._select_random_node(trace_id, db_name, endpoint)

        if err is not None:
            sync_cnt = self._sync_all_node_info_fire_and_forget()
            node_idx, _, retry_err = self._select_random_node(trace_id, db_name, endpoint)
            if sync_cnt > 0:
                logger.info(
                    "[selectNode]: sync all nodes[%d] and try again result: nodeIdx: %d, err: %s",
                    sync_cnt, node_idx, retry_err,
                )
            return node_idx, retry_err

        # recover problematic nodes in background
        now = time.time()
        for i in problematic_nodes:
            n = self.candidates[i]
            if n.next_check_at > now:
                continue
            n.next_check_at = now + 15
            asyncio.ensure_future(self._fetch_and_update_node(n))

        return node_idx, None

    def _select_random_node(
        self, trace_id: str, db_name: str, endpoint: EndpointType
    ) -> tuple[int, list[int], HaveError | None]:
        if not self.candidates:
            return -1, [], HaveError(
                "NodeSelectionError",
                "Node Candidates are not initialized yet.",
            )

        ds_candidates: list[tuple[int, int, float]] = []  # (nodeIdx, dsIdx, weight)
        node_indexes: list[int] = []
        now = time.time()

        for i, n in enumerate(self.candidates):
            if n.status != "SERVING":
                if n.next_check_at < now:
                    node_indexes.append(i)
                continue

            problematic = False
            for j, ds in enumerate(n.datasources):
                if ds.database_name != db_name:
                    continue
                if not ds.active:
                    problematic = True
                    continue
                if endpoint == EndpointType.QUERY and (ds.max_conns - ds.min_write_conns < 1):
                    continue
                if endpoint == EndpointType.EXECUTE and ds.max_write_conns < 1:
                    continue
                if endpoint == EndpointType.TX_BEGIN and ds.max_write_conns < 1:
                    continue

                if endpoint == EndpointType.QUERY:
                    weight = float(ds.max_conns - ds.min_write_conns)
                elif endpoint == EndpointType.EXECUTE:
                    weight = float(ds.max_write_conns)
                elif endpoint == EndpointType.TX_BEGIN:
                    weight = float(ds.max_write_conns * 7 // 10)
                else:
                    weight = float(ds.max_conns)

                if weight <= 0:
                    continue
                ds_candidates.append((i, j, weight))

            if problematic and n.next_check_at < now:
                node_indexes.append(i)

        if not ds_candidates:
            logger.warning(
                "### %s [selectNode]: No available datasource for database[%s] and endpoint type[%d]",
                trace_id, db_name, endpoint,
            )
            return -1, node_indexes, HaveError(
                "NodeSelectionError",
                f"No available datasource for database[{db_name}] and endpoint type[{endpoint}]",
            )

        total = sum(w for _, _, w in ds_candidates)
        r = random.random() * total
        for node_i, ds_i, w in ds_candidates:
            r -= w
            if r <= 0:
                return node_i, node_indexes, None

        last = ds_candidates[-1]
        return last[0], node_indexes, None

    # ------------------------------------------------------------------
    # Health check / node info sync
    # ------------------------------------------------------------------

    async def _sync_all_node_info(self) -> str:
        now = time.time()
        tasks: list[asyncio.Task[None]] = []

        for n in self.candidates:
            if n.next_check_at > now:
                continue
            n.next_check_at = now + 15
            tasks.append(asyncio.ensure_future(self._fetch_and_update_node(n)))

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        if not self.candidates or not self.candidates[0].datasources:
            return ""
        return self.candidates[0].datasources[0].database_name

    def _sync_all_node_info_fire_and_forget(self) -> int:
        now = time.time()
        cnt = 0
        for n in self.candidates:
            if n.next_check_at > now:
                continue
            n.next_check_at = now + 15
            cnt += 1
            asyncio.ensure_future(self._fetch_and_update_node(n))
        return cnt

    async def _fetch_and_update_node(self, node: NodeInfo) -> None:
        try:
            info = await self._fetch_node_info(node.base_url, node.secret_key)
            node.node_id = info.get("nodeId", "")
            node.status = info.get("status", "")
            node.max_http_queue = info.get("maxHttpQueue", 0)
            raw_ds = info.get("datasources") or []
            node.datasources = []
            for d in raw_ds:
                node.datasources.append(
                    DatasourceInfo(
                        datasource_id=d.get("datasourceId", ""),
                        database_name=d.get("databaseName", ""),
                        active=bool(d.get("active", False)),
                        max_conns=d.get("maxConns", 0),
                        max_write_conns=d.get("maxWriteConns", 0),
                        min_write_conns=d.get("minWriteConns", 0),
                    )
                )
        except Exception as e:
            logger.warning("### [Warning] Failed to fetch node info %s: %s", node.base_url, e)
            node.status = "HEALZERR"

    async def _fetch_node_info(self, base_url: str, secret_key: str) -> dict[str, Any]:
        assert self._session is not None
        async with self._session.get(
            base_url + "/healz",
            headers={HEADER_SECRET_KEY: secret_key},
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            body = await resp.read()
            return json.loads(body)

    def _find_node_by_id(self, node_id: str) -> int:
        for i, c in enumerate(self.candidates):
            if c.node_id == node_id:
                return i
        return -1


def _json_serial(obj: Any) -> Any:
    """JSON serializer for objects not serializable by default json code."""
    from datetime import datetime as _dt
    if isinstance(obj, _dt):
        return obj.isoformat()
    raise TypeError(f"Type {type(obj)} not serializable")
