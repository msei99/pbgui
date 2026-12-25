"""Resume the approving chat once a native job or batch has settled."""

import asyncio
import json
import math
import re
import time
from uuid import UUID

from fastapi import HTTPException
from logging_helpers import human_log as _log

SERVICE = "AIChat"
_HEX = re.compile("[0-9a-f]{32}")
_DONE = {"completed", "complete", "failed", "error", "cancelled", "unconfirmed", "stopped", "paused", "missing"}
POLL_SECONDS = 5
_MAX_WAIT = 7 * 86400


def subscription(proposal_id, result):
    """Project only supported execution receipts, never arbitrary model arguments."""
    if result.get("status") != "executed" or not _HEX.fullmatch(proposal_id):
        return None
    action = result.get("action")
    if action == "queue_backtests":
        kind = "baseline" if result.get("kind") == "training_baseline" else "backtest"
        if result.get("kind") == "strategy_study":
            kind = "strategy_study"
        ids = [result.get("job_id")] if kind == "baseline" else [r.get("filename") for r in result.get("queued", [])]
    elif action == "run_ai_loop":
        kind, ids = "loop", [result.get("loop_id") or result.get("id")]
    elif action == "run_vast_optimizer":
        kind, ids = "vast", [result.get("job_id")]
    elif action == "start_optimize_queue":
        kind, ids = "optimizer", [r.get("queue_id") for r in result.get("started", [])]
    elif action in {"queue", "save_and_queue"}:
        kind, ids = "optimizer", [result.get("filename")]
    else:
        return None
    item = dict(kind=kind, version=result.get("version", "v8"), ids=ids, created=time.time())
    return item if valid(proposal_id, item) else None


def valid(key, item):
    """Reject invalid identifiers before any persisted reference reaches a store."""
    if not isinstance(item, dict) or not _HEX.fullmatch(key):
        return False
    ids, kind = item.get("ids"), item.get("kind")
    if (kind not in ("vast", "loop", "optimizer", "backtest", "baseline", "strategy_study")
            or item.get("version") not in ("v8", "v9")
            or not isinstance(item.get("created"), (int, float))
            or not math.isfinite(item["created"]) or item["created"] > time.time() + 60
            or not isinstance(ids, list) or not 1 <= len(ids) <= 128):
        return False
    try:
        return all(isinstance(i, str) and (_HEX.fullmatch(i) if kind in ("vast", "loop")
                                          else str(UUID(i)) == i) for i in ids)
    except ValueError:
        return False


def _status(owner, item, identifier):
    """Read a single native state without listing results or contacting a cloud provider."""
    kind, native = item["kind"], item["version"] == "v9"
    if kind == "loop":
        from api import loop_optimizer_v8, loop_optimizer_v9
        store = (loop_optimizer_v9 if native else loop_optimizer_v8)._controller.store
        return store.read(owner, identifier, fields={"status"}, prefer_cached_fields=True)["status"]
    if kind == "vast":
        from vast_queue import CloudQueue
        from vast_provider import VastError
        try:
            row = CloudQueue().store.read(identifier)
        except VastError as exc:
            if exc.status == 404:
                return "missing"
            raise
        if row.get("runtime", "pb8") != ("pb9" if native else "pb8") or row.get("kind") == "worker" or row.get("loop_id"):
            return "missing"
        return row["status"]
    if kind == "optimizer":
        from api import optimize_v8, optimize_v9
        api = (optimize_v9 if native else optimize_v8).engine
    elif native:
        from api import backtest_v9
        return backtest_v9._job_status(identifier)[0]
    else:
        from api import backtest_v8 as api
    path = api._queue_file(identifier)
    if not path.is_file():
        return "missing"
    data = api._read_json(path)
    return api._queue_status(data)[0] if data.get("filename") == identifier else "missing"


def completion(owner, key, item):
    """Wait for every batch member. Only send validated IDs and fixed status labels."""
    if time.time() - item["created"] > _MAX_WAIT:
        return "Monitoring expired after seven days. Check the queue for current status."
    states = {}
    for identifier in item["ids"]:
        try:
            status = _status(owner, item, identifier)
        except (FileNotFoundError, HTTPException) as exc:
            if getattr(exc, "status_code", 404) != 404:
                raise
            status = "missing"
        if status not in _DONE:
            return None
        states[identifier] = status
    guidance = {
        "baseline": "Read get_pb9_training_baseline with proposal_id. Show each training window, worst metrics and requested limits.",
        "loop": "Read the owned AI Loop status and summarize its outcome or pause reason.",
        "vast": "Read get_vast_optimizer_job with version and job_id. Check the actual stop reason.",
        "backtest": "Report the batch outcome and compare the available backtests as requested.",
        "optimizer": "Check the optimizer results and report the actual stop reason.",
    }[item["kind"]]
    return ("PBGui automatic job notification for an earlier approved action. " + guidance
            + " Use the original request for this job only. Explain failures or missing results. "
            "Do not start other jobs, retry, save, rent or approve anything. Any requested change needs a separate proposal. "
            + json.dumps(dict(proposal_id=key, version=item["version"], jobs=states)))


async def monitor(service):
    """One service-owned monitor for all pending chats. Exit when no work remains."""
    decisions = {}
    try:
        await _monitor(service, decisions)
    finally:
        for _, task in decisions.values():
            task.cancel()
        await asyncio.gather(*(task for _, task in decisions.values()), return_exceptions=True)


async def _monitor(service, decisions):
    """Poll independent watches while Claude evaluates individual completed rounds."""
    from ai_chat import AIChatError
    from ai_capabilities import AICapabilityService
    retry_at = {}
    while service.accepting_turns:
        await asyncio.sleep(POLL_SECONDS)
        pending = [c for c in service.conversations.values() if c.job_watches and not c.closed]
        active = {(c.owner, c.id, key) for c in pending for key in c.job_watches}
        for identity in set(decisions) - active:
            _, task = decisions.pop(identity)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if not pending:
            return
        retry_at = {key: retry_at[key] for chat in pending for key in chat.job_watches if key in retry_at}
        for chat in pending:
            if chat.busy or chat.id in service.active_tasks:
                continue
            for key, item in list(chat.job_watches.items()):
                if time.monotonic() < retry_at.get(key, 0):
                    continue
                try:
                    if item["kind"] == "strategy_study":
                        import ai_strategy_study
                        import ai_strategy_advisor
                        identity = (chat.owner, chat.id, key)
                        decision = None
                        if identity in decisions:
                            number, task = decisions[identity]
                            if not task.done():
                                continue
                            decision = (number, task.result() if not task.cancelled() else
                                        {'error': 'Claude decision unavailable'})
                        proposal = await service.capabilities._owned_proposal(chat.owner, key)
                        if chat.closed or chat.job_watches.get(key) != item or not service.accepting_turns:
                            continue
                        message = await AICapabilityService._to_thread_uncancellable(
                            ai_strategy_study.advance, service.capabilities, proposal, chat.id, item, decision)
                        decisions.pop(identity, None)
                        if isinstance(message, dict):
                            if not chat.closed and chat.job_watches.get(key) == item and service.accepting_turns:
                                task = asyncio.create_task(ai_strategy_advisor.decide(
                                    service, proposal, message['evidence']), name='ai-study-decision')
                                decisions[identity] = (message['round'], task)
                            continue
                    else:
                        message = await AICapabilityService._to_thread_uncancellable(completion, chat.owner, key, item)
                    retry_at.pop(key, None)
                    if not message:
                        continue
                    await service.start_turn(chat.owner, chat.id, message, internal=True, job_watch=(key, item))
                    break
                except AIChatError as exc:
                    if chat.busy or not service.accepting_turns or str(exc) == "AI turn capacity reached":
                        break
                    _log(SERVICE, "Job follow-up unavailable", level="WARNING")
                    async with service.state_lock:
                        if not chat.closed and chat.job_watches.get(key) == item:
                            chat.job_watches.pop(key)
                            chat.last_error = "Job monitoring ended. AI unavailable. Check the queue for results."
                            chat.revision += 1
                            try:
                                service._persist_conversation(chat)
                            except (OSError, AIChatError) as error:
                                _log(SERVICE, f"Cannot persist job notification: {type(error).__name__}", level="WARNING")
                except Exception as exc:
                    retry_at[key] = time.monotonic() + 300
                    _log(SERVICE, f"Job status check failed: {type(exc).__name__}", level="WARNING")


async def restore(service):
    """Recover indexed conversations without scanning the contents of unrelated chats."""
    for path in service.conversation_root.glob("*/*.watch"):
        owner = path.parent.name
        if _HEX.fullmatch(owner) and _HEX.fullmatch(path.stem) and not path.parent.is_symlink():
            try:
                await service._ensure_owner_loaded(owner)
            except (OSError, RuntimeError, ValueError) as exc:
                _log(SERVICE, f"Job monitor restore failed: {type(exc).__name__}", level="WARNING")
    if any(chat.job_watches for chat in service.conversations.values()):
        service.start_job_monitor()
