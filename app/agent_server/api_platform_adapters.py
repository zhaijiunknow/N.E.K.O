"""Platform-neutral, authenticated console discovery and lifecycle endpoints."""
from __future__ import annotations

import asyncio
from typing import Any
from fastapi import APIRouter, HTTPException
from fastapi.responses import StreamingResponse


async def platform_state_events(registry):
    """Coalesce invalidations without polling state or exposing transport payloads."""
    changed = asyncio.Event()
    unsubscribe = registry.subscribe_changes(changed.set)
    try:
        # Subscribe before the initial event so a concurrent mutation cannot be lost.
        changed.set()
        while not registry.closed:
            await changed.wait()
            changed.clear()
            if registry.closed:
                break
            yield "event: changed\ndata: {}\n\n"
    finally:
        unsubscribe()


def register_platform_adapter_routes(router: APIRouter, get_host: Any) -> None:
    async def registry_and_adapter(adapter_id: str) -> tuple[Any, Any]:
        registry = (await get_host()).platform_adapters
        try:
            return registry, registry.get(adapter_id)
        except KeyError:
            raise HTTPException(404, {"code": "platform_adapter_not_found"}) from None

    @router.get("/platform-adapters")
    async def catalog() -> dict:
        registry = (await get_host()).platform_adapters
        return {"adapters": await registry.snapshots()}

    @router.get("/platform-adapters/events")
    async def events() -> StreamingResponse:
        registry = (await get_host()).platform_adapters
        return StreamingResponse(platform_state_events(registry), media_type="text/event-stream",
            headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})

    @router.get("/platform-adapters/{adapter_id}")
    async def status(adapter_id: str) -> dict:
        registry, _ = await registry_and_adapter(adapter_id)
        return await registry.snapshot(adapter_id)

    async def control(adapter_id: str, method: str) -> dict:
        registry, _ = await registry_and_adapter(adapter_id)
        try:
            return await registry.control(adapter_id, method)
        except Exception:
            # Never serialize transport exceptions, credentials, IDs or upstream bodies.
            raise HTTPException(503, {"code": "platform_adapter_action_failed"}) from None

    @router.post("/platform-adapters/{adapter_id}/start")
    async def start(adapter_id: str) -> dict:
        return await control(adapter_id, "start")

    @router.post("/platform-adapters/{adapter_id}/stop")
    async def stop(adapter_id: str) -> dict:
        return await control(adapter_id, "stop")
