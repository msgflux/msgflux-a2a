"""End-to-end tests for the msgflux A2A service extension and client."""

from __future__ import annotations

import asyncio
import socket
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import pytest
import uvicorn
from msgflux.data.stores import InMemoryCheckpointStore
from msgflux.models.response import ModelResponse
from msgflux.nn import Agent
from msgflux.runtime.context import get_execution_context
from msgflux.runtime.service import AgentService, AgentSession, SQLiteServiceStore
from msgflux.runtime.service.http import create_service_app

from msgflux_a2a import (
    A2AAgent,
    A2AClient,
    A2AError,
    A2AExtension,
    Message,
    Part,
    Role,
    Task,
    TaskState,
    get_task_text,
)
from msgflux_a2a.errors import (
    CONTENT_TYPE_NOT_SUPPORTED,
    METHOD_NOT_FOUND,
    TASK_NOT_FOUND,
)
from msgflux_a2a.store import SQLiteTaskStore
from msgflux_a2a.types import TaskStatus


def _response(text="hello from agent"):
    response = ModelResponse()
    response.set_response_type("text_generation")
    response.add(text)
    response.reasoning = None
    return response


def _agent(text="hello from agent"):
    model = Mock()
    model.model_type = "chat_completion"
    agent = Agent(
        name="main",
        model=model,
        checkpoint_store=InMemoryCheckpointStore(),
    )
    agent.generator.aforward = AsyncMock(return_value=_response(text))
    return agent


@asynccontextmanager
async def _harness(agent, *, extension_kwargs=None):
    service = AgentService(store=SQLiteServiceStore())
    service.register("main", lambda _thread_id: AgentSession(agent))
    extension = A2AExtension(agent_id="main", **(extension_kwargs or {}))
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
        yield service, client, extension
    finally:
        await client.close()
        server.should_exit = True
        try:
            await asyncio.wait_for(server_task, 5)
        except TimeoutError:
            server_task.cancel()
            await asyncio.gather(server_task, return_exceptions=True)
        sock.close()
        await extension.aclose()
        await service.aclose()
        service.store.close()


@pytest.mark.asyncio
async def test_card_discovery_and_send_message():
    agent = _agent()
    async with _harness(agent) as (_service, client, _extension):
        card = await client.get_agent_card()
        assert card.name == "main"
        assert card.capabilities.streaming is True
        assert card.default_input_modes == ["text/plain"]
        assert card.default_output_modes == ["text/plain"]
        assert card.supported_interfaces[0].protocol_binding == "JSONRPC"
        assert card.supported_interfaces[0].url.endswith("/a2a")
        assert card.skills[0].id == "main"

        task = await client.send_message("hello")
        assert isinstance(task, Task)
        assert task.status.state == TaskState.COMPLETED
        assert get_task_text(task) == "hello from agent"
        assert task.history[0].role == Role.USER
        assert task.history[0].parts[0].text == "hello"

        fetched = await client.get_task(task.id)
        assert fetched.id == task.id
        assert fetched.status.state == TaskState.COMPLETED

        listed = await client.list_tasks()
        assert listed.total_size == 1
        assert listed.tasks[0].id == task.id


@pytest.mark.asyncio
async def test_stream_message_and_subscribe_terminal_task():
    agent = _agent("hello stream")
    async with _harness(agent) as (_service, client, _extension):
        events = [event async for event in client.stream_message("hello")]
        assert events[0].task is not None
        assert events[0].task.status.state == TaskState.WORKING
        artifact_events = [e for e in events if e.artifact_update is not None]
        text = "".join(
            part.text or ""
            for event in artifact_events
            for part in event.artifact_update.artifact.parts
        )
        assert text == "hello stream"
        status_events = [e for e in events if e.status_update is not None]
        assert status_events[-1].status_update.status.state == TaskState.COMPLETED

        task_id = events[0].task.id
        subscribed = [event async for event in client.subscribe(task_id)]
        assert len(subscribed) == 1
        assert subscribed[0].task is not None
        assert subscribed[0].task.id == task_id
        assert subscribed[0].task.status.state == TaskState.COMPLETED


@pytest.mark.asyncio
async def test_idempotency_and_context_grouping():
    agent = _agent()
    async with _harness(agent) as (_service, client, _extension):
        first = await client.send_message("hello", message_id="message-1")
        duplicate = await client.send_message(
            "hello",
            context_id=first.context_id,
            message_id="message-1",
        )
        assert duplicate.id == first.id
        second = await client.send_message("again", context_id=first.context_id)
        assert second.id != first.id
        assert second.context_id == first.context_id

        listed = await client.list_tasks(context_id=first.context_id)
        assert listed.total_size == 2
        assert {task.id for task in listed.tasks} == {first.id, second.id}


@pytest.mark.asyncio
async def test_error_mapping_and_text_only_parts():
    agent = _agent()
    async with _harness(agent) as (_service, client, _extension):
        with pytest.raises(A2AError) as missing:
            await client.get_task("missing")
        assert missing.value.code == TASK_NOT_FOUND

        file_message = Message(
            message_id="message-file",
            role=Role.USER,
            parts=[
                Part(
                    url="https://example.com/file.pdf",
                    media_type="application/pdf",
                )
            ],
        )
        with pytest.raises(A2AError) as unsupported:
            await client.send_message(file_message)
        assert unsupported.value.code == CONTENT_TYPE_NOT_SUPPORTED

        with pytest.raises(A2AError) as unknown:
            await client._rpc("UnknownMethod", {})
        assert unknown.value.code == METHOD_NOT_FOUND


@pytest.mark.asyncio
async def test_cancel_running_task():
    entered = asyncio.Event()
    agent = _agent()

    async def delayed(*_args, **_kwargs):
        entered.set()
        signal = get_execution_context()["abort_signal"]
        await signal.wait()
        return _response("late")

    agent.generator.aforward = AsyncMock(side_effect=delayed)
    async with _harness(agent) as (_service, client, _extension):
        stream = client.stream_message("slow")
        first = await anext(stream)
        assert first.task is not None
        task_id = first.task.id
        await asyncio.wait_for(entered.wait(), timeout=2)
        canceled = await client.cancel_task(task_id)
        assert canceled.status.state == TaskState.CANCELED
        await stream.aclose()


@pytest.mark.asyncio
async def test_a2a_agent_tool_reuses_context():
    agent = _agent("tool reply")
    async with _harness(agent) as (_service, client, _extension):
        tool = A2AAgent(client.base_url, client=client)
        assert await tool.acall("hello") == "tool reply"
        first_context = tool.context_id
        assert first_context
        assert await tool.acall("again") == "tool reply"
        assert tool.context_id == first_context
        listed = await client.list_tasks(context_id=first_context)
        assert listed.total_size == 2


def test_a2a_agent_exposes_msgflux_tool_schema():
    model = Mock()
    model.model_type = "chat_completion"
    tool = A2AAgent("http://127.0.0.1:1", token="secret")
    agent = Agent(
        name="coordinator",
        model=model,
        tools=[tool],
        checkpoint_store=InMemoryCheckpointStore(),
    )
    schemas = agent.tool_library.get_tool_json_schemas()
    assert len(schemas) == 1
    schema = schemas[0]["function"]
    assert schema["name"] == "a2a_agent"
    assert schema["parameters"]["properties"]["message"]["type"] == "string"
    assert schema["parameters"]["required"] == ["message"]


def test_task_store_persists_records(tmp_path):
    path = tmp_path / "a2a.sqlite3"
    store = SQLiteTaskStore(path)
    task = Task(
        id="task-1",
        context_id="context-1",
        status=TaskStatus(state=TaskState.COMPLETED),
    )
    store.save(task, thread_id="a2a:context-1", run_id="task-1", request_id="message-1")
    store.close()

    reopened = SQLiteTaskStore(path)
    try:
        record = reopened.get("task-1")
        assert record is not None
        assert record.task == task
        assert record.thread_id == "a2a:context-1"
        by_request = reopened.get_by_request("a2a:context-1", "message-1")
        assert by_request is not None
        assert by_request.task == task
    finally:
        reopened.close()


def test_entry_point_exposes_a2a_service_extension():
    from msgflux.runtime.service.extensions import (
        ServiceExtensionCatalog,
        ServiceExtensionConfig,
    )

    catalog = ServiceExtensionCatalog({"a2a": ServiceExtensionConfig()})
    info = catalog.resolve("a2a")
    assert info.factory == "msgflux_a2a.extension:A2AExtension"
    extension = catalog.create("a2a")
    assert isinstance(extension, A2AExtension)
    assert extension.name == "a2a"
