"""Live end-to-end tests using a real msgflux model provider."""

from __future__ import annotations

import asyncio
import os
import socket
from contextlib import asynccontextmanager

import msgflux as mf
import pytest
import uvicorn
from msgflux.data.stores import InMemoryCheckpointStore
from msgflux.nn import Agent
from msgflux.runtime.service import AgentService, AgentSession, SQLiteServiceStore
from msgflux.runtime.service.http import create_service_app

from msgflux_a2a import (
    A2AAgent,
    A2AClient,
    A2AExtension,
    TaskState,
    get_task_text,
)

pytestmark = pytest.mark.skipif(
    not os.environ.get("OPENCODE_GO_API_KEY"),
    reason="OPENCODE_GO_API_KEY is required for live A2A tests",
)


@asynccontextmanager
async def _live_server():
    models = []

    def _session(_thread):
        model = mf.Model.chat_completion("opencode-go/deepseek-v4.1-flash")
        models.append(model)
        agent = Agent(
            name="main",
            model=model,
            system_prompt=(
                "You are a concise assistant. Follow exact output instructions."
            ),
            config={"stream": True},
            checkpoint_store=InMemoryCheckpointStore(),
        )
        return AgentSession(agent)

    service = AgentService(store=SQLiteServiceStore())
    service.register("main", _session)
    extension = A2AExtension(agent_id="main")
    app = create_service_app(service, token="secret", extensions=[extension])
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    sock.setblocking(False)
    port = sock.getsockname()[1]
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="warning",
        access_log=False,
        lifespan="on",
    )
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:
        if server_task.done():
            await server_task
        await asyncio.sleep(0.01)
    url = f"http://127.0.0.1:{port}"
    client = await A2AClient.discover(url, token="secret")
    try:
        yield url, client
    finally:
        await client.close()
        server.should_exit = True
        try:
            await asyncio.wait_for(server_task, 10)
        except TimeoutError:
            server_task.cancel()
            await asyncio.gather(server_task, return_exceptions=True)
        sock.close()
        await extension.aclose()
        await service.aclose()
        service.store.close()
        for model in models:
            await model.aclose()


@pytest.mark.asyncio
async def test_live_a2a_send_stream_and_tool():
    async with _live_server() as (url, client):
        card = await client.get_agent_card()
        assert card.name == "main"
        assert card.supported_interfaces[0].url == f"{url}/a2a"

        task = await client.send_message("Reply with exactly A2A_OK and nothing else.")
        assert task.status.state == TaskState.COMPLETED
        assert "A2A_OK" in get_task_text(task)

        events = [
            event
            async for event in client.stream_message(
                "Reply with exactly A2A_STREAM_OK and nothing else."
            )
        ]
        assert events[0].task is not None
        artifact_text = "".join(
            part.text or ""
            for event in events
            if event.artifact_update is not None
            for part in event.artifact_update.artifact.parts
        )
        assert "A2A_STREAM_OK" in artifact_text
        assert any(
            event.status_update is not None
            and event.status_update.status.state == TaskState.COMPLETED
            for event in events
        )

        tool = A2AAgent(url, token="secret")
        reply = await tool.acall("Reply with exactly A2A_TOOL_OK and nothing else.")
        assert "A2A_TOOL_OK" in reply
