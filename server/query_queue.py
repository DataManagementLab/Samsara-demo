import asyncio
import os
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable

import ujson
from fastapi import WebSocket


MIN_MANUAL_DESCRIPTION_LENGTH = 12
MAX_MANUAL_DESCRIPTION_LENGTH = 280


def _to_title(value: str) -> str:
    return value.replace("-", " ").strip().title()


class ManualQueryGenerationError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass
class QueueItem:
    id: str
    query_id: str
    label: str
    # One prompt per pipeline. They differ in what they ask for when there is
    # nothing to report: the optimized prompt answers 'skip', which arms
    # MapLLMSkip's frame-skip counter, while the naive prompt answers 'empty'
    # and must never say 'skip'.
    prompt_naive: str
    prompt_optimized: str
    description: str
    kind: str
    client_id: str
    submitted_at: float


class QueryQueueService:
    def __init__(
        self,
        queue_manager,
        active_manager,
        prompt_path: str,
        delay_seconds: int = 30,
        manual_prompt_generator: Callable[[str], Awaitable[dict]] | None = None,
        min_manual_description_length: int = MIN_MANUAL_DESCRIPTION_LENGTH,
        max_manual_description_length: int = MAX_MANUAL_DESCRIPTION_LENGTH,
    ):
        self.queue_manager = queue_manager
        self.active_manager = active_manager
        self.delay_seconds = delay_seconds
        self.manual_prompt_generator = manual_prompt_generator
        self.min_manual_description_length = min_manual_description_length
        self.max_manual_description_length = max_manual_description_length
        self.prompts = ujson.loads(Path(prompt_path).read_text())
        self.active_query = os.getenv("DEFAULT_QUERY", "color-detect")
        if self.active_query not in self.prompts:
            self.active_query = next(iter(self.prompts))
        self.active_prompt_naive, self.active_prompt_optimized = (
            self._prompts_for(self.active_query)
        )
        self.active_label = _to_title(self.active_query)
        self.active_kind = "preset"
        self.active_description = ""
        self.active_since = time.time()
        self.active_until: float | None = None
        self.queue: list[QueueItem] = []
        self.pending_clients: set[str] = set()
        self.lock = asyncio.Lock()
        self.wakeup = asyncio.Event()
        self.task: asyncio.Task | None = None

    def start(self):
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self.run())

    def stop(self):
        if self.task:
            self.task.cancel()

    def _prompts_for(self, query_id):
        entry = self.prompts[query_id]

        # Tolerates the pre-split {query: "prompt"} shape so an older
        # prompts.json still boots instead of indexing a str.
        if isinstance(entry, str):
            return entry, entry

        return entry["naive"], entry["optimized"]

    def active_payload(self):
        return {
            "type": "active-query",
            "query": self.active_query,
            "queryId": self.active_query,
            "label": self.active_label,
            "kind": self.active_kind,
            "description": self.active_description,
            "promptNaive": self.active_prompt_naive,
            "promptOptimized": self.active_prompt_optimized,
            # Kept so a camera-capture.py that predates the split still gets a
            # usable prompt. The optimized one, because that is what the
            # single-prompt build was effectively running.
            "prompt": self.active_prompt_optimized,
        }

    async def broadcast_send_video(self, enabled: bool):
        await self.active_manager.broadcast({
            "type": "send-video",
            "send": enabled,
        })

    def queue_payload(self):
        now = time.time()
        active_remaining = 0
        if self.active_until is not None:
            active_remaining = max(0, int(round(self.active_until - now)))

        upcoming = []
        for index, item in enumerate(self.queue):
            upcoming.append({
                "id": item.id,
                "query": item.query_id,
                "queryId": item.query_id,
                "label": item.label,
                "kind": item.kind,
                "description": item.description,
                "status": "queued",
                "etaSec": active_remaining + (index * self.delay_seconds),
                "submittedAt": item.submitted_at,
            })

        return {
            "active": self.active_query,
            "activeQueryId": self.active_query,
            "activeLabel": self.active_label,
            "activeKind": self.active_kind,
            "activeDescription": self.active_description,
            "activeSince": self.active_since,
            "activeRemainingSec": active_remaining,
            "delaySeconds": self.delay_seconds,
            "upcoming": upcoming,
        }

    async def broadcast_state(self):
        await self.queue_manager.broadcast(self.queue_payload())

    async def broadcast_active(self):
        await self.active_manager.broadcast(self.active_payload())

    @staticmethod
    def _error(code: str, message: str, extra: dict | None = None):
        payload = {
            "ok": False,
            "errorCode": code,
            "errorMessage": message,
        }
        if extra:
            payload.update(extra)
        return payload

    def _parse_submit_payload(self, payload: str | dict):
        if isinstance(payload, str):
            query_id = payload.strip()
            return {
                "kind": "preset",
                "queryId": query_id,
            }

        if not isinstance(payload, dict):
            raise ManualQueryGenerationError("invalid_input", "Invalid query submission payload")

        if "description" in payload:
            return {
                "kind": "manual",
                "description": str(payload.get("description", "")).strip(),
            }

        query_id = str(payload.get("queryId") or payload.get("query") or "").strip()
        return {
            "kind": str(payload.get("kind") or "preset").strip() or "preset",
            "queryId": query_id,
        }

    async def _generate_manual_prompt(self, description: str):
        if self.manual_prompt_generator is None:
            raise ManualQueryGenerationError(
                "openai_unavailable",
                "Manual query generation is not configured on the server",
            )

        result = await self.manual_prompt_generator(description)
        label = str(result.get("label", "")).strip()

        # "prompt" is the pre-split key; a generator that still returns it
        # supplies both variants rather than failing the submission.
        legacy = str(result.get("prompt", "")).strip()
        prompt_naive = str(result.get("promptNaive", "")).strip() or legacy
        prompt_optimized = str(result.get("promptOptimized", "")).strip() or legacy

        if not label or not prompt_naive or not prompt_optimized:
            raise ManualQueryGenerationError(
                "openai_bad_response",
                "Generated query is missing label or prompt",
            )

        return {
            "label": label,
            "promptNaive": prompt_naive,
            "promptOptimized": prompt_optimized,
            "queryId": str(result.get("queryId") or f"manual-{uuid.uuid4().hex[:10]}"),
        }

    async def submit(self, payload: str | dict, client_id: str, admin: bool = False):
        try:
            parsed = self._parse_submit_payload(payload)
        except ManualQueryGenerationError as exc:
            return self._error(exc.code, exc.message)

        kind = parsed.get("kind", "preset")
        query_id = str(parsed.get("queryId", "")).strip()
        description = str(parsed.get("description", "")).strip()

        if not admin:
            async with self.lock:
                if client_id in self.pending_clients:
                    return self._error(
                        "pending_query_exists",
                        "You already have a queued query pending",
                    )
                self.pending_clients.add(client_id)

        if kind == "manual":
            if len(description) < self.min_manual_description_length:
                if not admin:
                    async with self.lock:
                        self.pending_clients.discard(client_id)
                return self._error(
                    "invalid_input",
                    f"Manual query description must have at least {self.min_manual_description_length} characters",
                )

            if len(description) > self.max_manual_description_length:
                if not admin:
                    async with self.lock:
                        self.pending_clients.discard(client_id)
                return self._error(
                    "invalid_input",
                    f"Manual query description must be at most {self.max_manual_description_length} characters",
                )

            try:
                generated = await self._generate_manual_prompt(description)
            except ManualQueryGenerationError as exc:
                if not admin:
                    async with self.lock:
                        self.pending_clients.discard(client_id)
                return self._error(exc.code, exc.message)
            except Exception:
                if not admin:
                    async with self.lock:
                        self.pending_clients.discard(client_id)
                return self._error(
                    "internal_error",
                    "Manual query generation failed unexpectedly",
                )

            item = QueueItem(
                id=str(uuid.uuid4()),
                query_id=generated["queryId"],
                label=generated["label"],
                prompt_naive=generated["promptNaive"],
                prompt_optimized=generated["promptOptimized"],
                description=description,
                kind="manual",
                client_id=client_id,
                submitted_at=time.time(),
            )
        else:
            if query_id not in self.prompts:
                if not admin:
                    async with self.lock:
                        self.pending_clients.discard(client_id)
                return self._error(
                    "unknown_query",
                    "Unknown preset query",
                    {"query": query_id},
                )

            preset_naive, preset_optimized = self._prompts_for(query_id)

            item = QueueItem(
                id=str(uuid.uuid4()),
                query_id=query_id,
                label=_to_title(query_id),
                prompt_naive=preset_naive,
                prompt_optimized=preset_optimized,
                description="",
                kind="preset",
                client_id=client_id,
                submitted_at=time.time(),
            )

        async with self.lock:
            self.queue.append(item)

            if self.active_until is None:
                self.active_until = time.time() + self.delay_seconds

            payload = self.queue_payload()
            self.wakeup.set()

        await self.broadcast_state()
        return {
            "ok": True,
            "item": item.id,
            "state": payload,
            "queryId": item.query_id,
            "label": item.label,
            "kind": item.kind,
        }

    async def remove_item(self, item_id: str):
        async with self.lock:
            remove_index = next((i for i, item in enumerate(self.queue) if item.id == item_id), None)
            if remove_index is None:
                return {"ok": False, "error": "item_not_found", "itemId": item_id}

            removed = self.queue.pop(remove_index)
            self.pending_clients.discard(removed.client_id)
            if not self.queue:
                self.active_until = None
            self.wakeup.set()
            payload = self.queue_payload()

        await self.broadcast_state()
        return {"ok": True, "state": payload}

    async def clear_queue(self):
        async with self.lock:
            self.queue = []
            self.pending_clients.clear()
            self.active_until = None
            self.wakeup.set()
            payload = self.queue_payload()

        await self.broadcast_state()
        return {"ok": True, "state": payload}

    async def move_item(self, item_id: str, new_index: int):
        async with self.lock:
            old_index = next((i for i, item in enumerate(self.queue) if item.id == item_id), None)
            if old_index is None:
                return {"ok": False, "error": "item_not_found", "itemId": item_id}

            if not isinstance(new_index, int):
                return {"ok": False, "error": "invalid_index"}

            if new_index < 0 or new_index >= len(self.queue):
                return {
                    "ok": False,
                    "error": "index_out_of_range",
                    "min": 0,
                    "max": max(0, len(self.queue) - 1),
                }

            if new_index == old_index:
                return {"ok": True, "state": self.queue_payload()}

            item = self.queue.pop(old_index)
            self.queue.insert(new_index, item)
            self.wakeup.set()
            payload = self.queue_payload()

        await self.broadcast_state()
        return {"ok": True, "state": payload}

    async def handle_admin_action(self, payload: dict):
        action = payload.get("action")
        if action == "remove":
            item_id = str(payload.get("itemId", "")).strip()
            if not item_id:
                return {"ok": False, "error": "missing_item_id"}
            return await self.remove_item(item_id)

        if action == "clear":
            return await self.clear_queue()

        if action == "move":
            item_id = str(payload.get("itemId", "")).strip()
            if not item_id:
                return {"ok": False, "error": "missing_item_id"}
            raw_index = payload.get("newIndex")
            if raw_index is None:
                return {"ok": False, "error": "invalid_index"}
            try:
                new_index = int(str(raw_index))
            except Exception:
                return {"ok": False, "error": "invalid_index"}
            return await self.move_item(item_id, new_index)

        return {"ok": False, "error": "unknown_action"}

    async def run(self):
        await self.broadcast_state()
        await self.broadcast_active()

        while True:
            async with self.lock:
                if not self.queue:
                    self.active_until = None
                    timeout = None
                else:
                    if self.active_until is None:
                        self.active_until = time.time() + self.delay_seconds
                    timeout = max(0, self.active_until - time.time())

            if timeout is None:
                await self.wakeup.wait()
                self.wakeup.clear()
                continue

            if timeout > 1:
                try:
                    await asyncio.wait_for(self.wakeup.wait(), timeout=1)
                    self.wakeup.clear()
                    continue
                except asyncio.TimeoutError:
                    await self.broadcast_state()
                    continue

            try:
                await asyncio.wait_for(self.wakeup.wait(), timeout=timeout)
                self.wakeup.clear()
                continue
            except asyncio.TimeoutError:
                pass

            async with self.lock:
                if not self.queue:
                    self.active_until = None
                    continue

                item = self.queue.pop(0)
                self.pending_clients.discard(item.client_id)
                self.active_query = item.query_id
                self.active_label = item.label
                self.active_kind = item.kind
                self.active_description = item.description
                self.active_prompt_naive = item.prompt_naive
                self.active_prompt_optimized = item.prompt_optimized
                self.active_since = time.time()
                self.active_until = self.active_since + self.delay_seconds if self.queue else None

            await self.broadcast_active()
            await self.broadcast_state()

    async def ws_submit_query(self, ws: WebSocket):
        await ws.accept()
        client_id = str(uuid.uuid4())
        try:
            while True:
                message = await ws.receive_text()
                payload: str | dict = message
                try:
                    decoded = ujson.loads(message)
                    if isinstance(decoded, dict):
                        payload = decoded
                except Exception:
                    payload = message

                result = await self.submit(payload, client_id=client_id)
                await ws.send_text(ujson.dumps(result))
        except Exception:
            pass

    async def ws_queue(self, ws: WebSocket):
        await self.queue_manager.connect(ws)
        try:
            await ws.send_text(ujson.dumps(self.queue_payload()))
            while True:
                await ws.receive_text()
        except Exception:
            self.queue_manager.disconnect(ws)

    async def ws_active_query(self, ws: WebSocket):
        await self.active_manager.connect(ws)
        try:
            await ws.send_text(ujson.dumps(self.active_payload()))
            while True:
                await ws.receive_text()
        except Exception:
            self.active_manager.disconnect(ws)

    async def ws_queue_admin(self, ws: WebSocket):
        await ws.accept()
        try:
            while True:
                message = await ws.receive_text()
                try:
                    payload = ujson.loads(message)
                except Exception:
                    await ws.send_text(ujson.dumps({"ok": False, "error": "invalid_json"}))
                    continue

                result = await self.handle_admin_action(payload)
                await ws.send_text(ujson.dumps(result))
        except Exception:
            pass