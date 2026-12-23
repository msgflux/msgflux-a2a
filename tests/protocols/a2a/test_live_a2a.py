"""Live end-to-end tests using a real msgflux model provider."""

from __future__ import annotations

import asyncio
import os
import socket
from contextlib import asynccontextmanager
from pathlib import Path

import httpx2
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
    Task,
    TaskState,
    get_task_text,
)

pytestmark = pytest.mark.skipif(
    not os.environ.get("OPENCODE_GO_API_KEY"),
    reason="OPENCODE_GO_API_KEY is required for live A2A tests",
)


@asynccontextmanager
async def _live_model():
    model = mf.Model.chat_completion("opencode-go/deepseek-v4.1-flash")
    try:
        yield model
    finally:
        await model.aclose()


@asynccontextmanager
async def _live_server(store_path: str | Path | None = None):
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
    extension = A2AExtension(
        agent_id="main",
        store_path=str(store_path) if store_path is not None else None,
    )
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
        assert card.supported_interfaces[1].protocol_binding == "HTTP+JSON"
        assert card.supported_interfaces[1].url == f"{url}/a2a"

        async with httpx2.AsyncClient(
            headers={"Authorization": "Bearer secret", "A2A-Version": "1.0"}
        ) as http:
            response = await http.post(
                f"{url}/a2a/message:send",
                json={
                    "message": {
                        "messageId": "live-rest-1",
                        "role": "ROLE_USER",
                        "parts": [
                            {
                                "text": (
                                    "Reply with exactly A2A_REST_OK and nothing else."
                                )
                            }
                        ],
                    }
                },
            )
            assert response.status_code == 200
            rest_task = response.json()["task"]
            assert rest_task["status"]["state"] == "TASK_STATE_COMPLETED"
            rest_text = "".join(
                part.get("text", "")
                for artifact in rest_task.get("artifacts", [])
                for part in artifact.get("parts", [])
            )
            assert "A2A_REST_OK" in rest_text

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


@pytest.mark.asyncio
async def test_live_a2a_persistence_listing_and_subscribe(tmp_path):
    store_path = tmp_path / "a2a.sqlite3"
    async with _live_server(store_path=store_path) as (_url, client):
        first = await client.send_message(
            "Reply with exactly LIVE_ONE and nothing else.",
            message_id="live-message-1",
        )
        assert isinstance(first, Task)
        assert first.status.state == TaskState.COMPLETED
        assert "LIVE_ONE" in get_task_text(first)

        duplicate = await client.send_message(
            "Reply with exactly LIVE_ONE and nothing else.",
            context_id=first.context_id,
            message_id="live-message-1",
        )
        assert duplicate.id == first.id
        assert get_task_text(duplicate) == get_task_text(first)

        second = await client.send_message(
            "Reply with exactly LIVE_TWO and nothing else.",
            context_id=first.context_id,
        )
        assert second.id != first.id
        assert second.context_id == first.context_id
        assert "LIVE_TWO" in get_task_text(second)

        fetched = await client.get_task(first.id)
        assert fetched.id == first.id
        assert fetched.status.state == TaskState.COMPLETED
        assert get_task_text(fetched) == get_task_text(first)

        page1 = await client.list_tasks(context_id=first.context_id, page_size=1)
        assert page1.total_size == 2
        assert len(page1.tasks) == 1
        assert page1.next_page_token
        page2 = await client.list_tasks(
            context_id=first.context_id,
            page_size=1,
            page_token=page1.next_page_token,
        )
        assert len(page2.tasks) == 1
        assert {task.id for task in [*page1.tasks, *page2.tasks]} == {
            first.id,
            second.id,
        }
        assert page2.next_page_token == ""

        completed = await client.list_tasks(
            context_id=first.context_id,
            status=TaskState.COMPLETED,
        )
        assert completed.total_size == 2
        after_future = await client.list_tasks(
            status_timestamp_after="2999-01-01T00:00:00Z"
        )
        assert after_future.total_size == 0
        after_past = await client.list_tasks(
            status_timestamp_after="2000-01-01T00:00:00Z"
        )
        assert after_past.total_size == 2

        subscribed = [event async for event in client.subscribe(first.id)]
        assert len(subscribed) == 1
        assert subscribed[0].task is not None
        assert subscribed[0].task.id == first.id
        assert subscribed[0].task.status.state == TaskState.COMPLETED

    async with _live_server(store_path=store_path) as (_url, reopened):
        persisted = await reopened.get_task(first.id)
        assert persisted.status.state == TaskState.COMPLETED
        assert "LIVE_ONE" in get_task_text(persisted)
        listed = await reopened.list_tasks(context_id=first.context_id)
        assert listed.total_size == 2


@pytest.mark.asyncio
async def test_live_agent_uses_a2a_tool():
    async with _live_server() as (url, _client):
        async with _live_model() as model:
            coordinator = Agent(
                name="coordinator",
                model=model,
                system_prompt=(
                    "You are a coordinator. You must call the available tool to get "
                    "the answer. Do not answer from memory. Return exactly the tool "
                    "result."
                ),
                tools=[A2AAgent(url, token="secret")],
                checkpoint_store=InMemoryCheckpointStore(),
            )
            result = await coordinator.acall(
                "Use the A2AAgent tool with the message: "
                "'Reply with exactly LIVE_COORDINATOR_OK and nothing else.' "
                "Then return the tool's answer."
            )
            assert "LIVE_COORDINATOR_OK" in str(result)
