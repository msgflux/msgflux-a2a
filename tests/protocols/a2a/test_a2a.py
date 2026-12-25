"""End-to-end tests for the msgflux A2A service extension and client."""

from __future__ import annotations

import asyncio
import json
import socket
import sqlite3
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import httpx2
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
    A2AClientError,
    A2AError,
    A2AExtension,
    Message,
    Part,
    Role,
    Task,
    TaskState,
    get_task_text,
)
from msgflux_a2a.protocols.a2a.auth import HarnessTokenAuth
from msgflux_a2a.protocols.a2a.errors import (
    CONTENT_TYPE_NOT_SUPPORTED,
    INVALID_PARAMS,
    METHOD_NOT_FOUND,
    TASK_NOT_FOUND,
)
from msgflux_a2a.protocols.a2a.store import SQLiteTaskStore
from msgflux_a2a.protocols.a2a.types import TaskStatus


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
async def _harness(
    agent=None,
    *,
    agent_factory=None,
    extension_kwargs=None,
    client_token=None,
):
    if client_token is None:
        client_token = "secret"
    service = AgentService(store=SQLiteServiceStore())
    if agent_factory is None:
        if agent is None:
            raise ValueError("provide an agent or agent_factory")
        service.register("main", lambda _thread_id: AgentSession(agent))
    else:
        service.register("main", agent_factory)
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
    client = await A2AClient.discover(url, token=client_token)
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
        assert len(card.supported_interfaces) == 2
        rest_interface = card.supported_interfaces[1]
        assert rest_interface.protocol_binding == "HTTP+JSON"
        assert rest_interface.protocol_version == "1.0"
        assert rest_interface.url.endswith("/a2a")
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
async def test_rest_binding_send_get_list_errors_and_unsupported():
    agent = _agent("hello rest")
    async with _harness(agent) as (_service, client, _extension):
        base = f"{client.base_url}/a2a"
        headers = {
            "Authorization": "Bearer secret",
            "A2A-Version": "1.0",
        }
        async with httpx2.AsyncClient(headers=headers) as http:
            request_body = {
                "message": {
                    "messageId": "rest-1",
                    "role": "ROLE_USER",
                    "parts": [{"text": "hello"}],
                },
                "configuration": {"acceptedOutputModes": ["text/plain"]},
            }
            response = await http.post(f"{base}/message:send", json=request_body)
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("application/a2a+json")
            task = response.json()["task"]
            assert task["status"]["state"] == "TASK_STATE_COMPLETED"
            artifact_text = "".join(
                part.get("text", "")
                for artifact in task.get("artifacts", [])
                for part in artifact.get("parts", [])
            )
            assert artifact_text == "hello rest"

            duplicate = await http.post(f"{base}/message:send", json=request_body)
            assert duplicate.status_code == 200
            assert duplicate.json()["task"]["id"] == task["id"]

            conflict_body = {
                "message": {
                    "messageId": "rest-1",
                    "contextId": task["contextId"],
                    "role": "ROLE_USER",
                    "parts": [{"text": "different"}],
                }
            }
            conflict = await http.post(f"{base}/message:send", json=conflict_body)
            assert conflict.status_code == 400
            error = conflict.json()["error"]
            assert error["code"] == 400
            assert error["status"] == "INVALID_ARGUMENT"
            assert error["details"][0]["reason"] == "INVALID_PARAMS"

            fetched = await http.get(
                f"{base}/tasks/{task['id']}",
                params={"historyLength": 1},
            )
            assert fetched.status_code == 200
            fetched_task = fetched.json()
            assert fetched_task["id"] == task["id"]
            assert len(fetched_task["history"]) == 1

            listed = await http.get(
                f"{base}/tasks",
                params={
                    "contextId": task["contextId"],
                    "pageSize": 10,
                    "includeArtifacts": "true",
                },
            )
            assert listed.status_code == 200
            listed_body = listed.json()
            assert listed_body["totalSize"] == 1
            assert listed_body["pageSize"] == 10
            assert listed_body["tasks"][0]["id"] == task["id"]

            missing = await http.get(f"{base}/tasks/missing")
            assert missing.status_code == 404
            missing_error = missing.json()["error"]
            assert missing_error["code"] == 404
            assert missing_error["status"] == "NOT_FOUND"
            assert missing_error["details"][0]["reason"] == "TASK_NOT_FOUND"

            cancel = await http.post(f"{base}/tasks/{task['id']}:cancel")
            assert cancel.status_code == 400
            assert (
                cancel.json()["error"]["details"][0]["reason"] == "TASK_NOT_CANCELABLE"
            )

            subscribe = await http.post(f"{base}/tasks/{task['id']}:subscribe")
            assert subscribe.status_code == 400
            assert (
                subscribe.json()["error"]["details"][0]["reason"]
                == "UNSUPPORTED_OPERATION"
            )

            push = await http.post(
                f"{base}/tasks/{task['id']}/pushNotificationConfigs",
                json={},
            )
            assert push.status_code == 400
            assert (
                push.json()["error"]["details"][0]["reason"]
                == "PUSH_NOTIFICATION_NOT_SUPPORTED"
            )

            extended = await http.get(f"{base}/extendedAgentCard")
            assert extended.status_code == 400
            assert (
                extended.json()["error"]["details"][0]["reason"]
                == "EXTENDED_AGENT_CARD_NOT_CONFIGURED"
            )


@pytest.mark.asyncio
async def test_rest_binding_streaming():
    agent = _agent("hello rest stream")
    async with _harness(agent) as (_service, client, _extension):
        base = f"{client.base_url}/a2a"
        headers = {
            "Authorization": "Bearer secret",
            "A2A-Version": "1.0",
        }
        async with httpx2.AsyncClient(headers=headers, timeout=10) as http:
            events = []
            async with http.stream(
                "POST",
                f"{base}/message:stream",
                json={
                    "message": {
                        "messageId": "rest-stream-1",
                        "role": "ROLE_USER",
                        "parts": [{"text": "hello"}],
                    }
                },
            ) as response:
                assert response.status_code == 200
                assert response.headers["content-type"].startswith("text/event-stream")
                async for line in response.aiter_lines():
                    if line.startswith("data: "):
                        events.append(json.loads(line[len("data: ") :]))
            assert events
            assert events[0].get("task") is not None
            artifact_text = "".join(
                part.get("text", "")
                for event in events
                if "artifactUpdate" in event
                for part in event["artifactUpdate"]["artifact"].get("parts", [])
            )
            assert artifact_text == "hello rest stream"
            assert any(
                event.get("statusUpdate", {}).get("status", {}).get("state")
                == "TASK_STATE_COMPLETED"
                for event in events
            )


@pytest.mark.asyncio
async def test_version_header_validation_in_both_bindings():
    agent = _agent()
    async with _harness(agent) as (_service, client, _extension):
        base = f"{client.base_url}/a2a"
        auth = {"Authorization": "Bearer secret"}
        async with httpx2.AsyncClient(headers=auth) as http:
            for version in ("", "0.3", "99.0"):
                bad_rest = await http.get(
                    f"{base}/tasks",
                    headers={"A2A-Version": version},
                )
                assert bad_rest.status_code == 400
                assert bad_rest.headers["content-type"].startswith(
                    "application/a2a+json"
                )
                error = bad_rest.json()["error"]
                assert error["code"] == 400
                assert error["status"] == "FAILED_PRECONDITION"
                assert error["details"][0]["reason"] == "VERSION_NOT_SUPPORTED"

            ok_rest = await http.get(f"{base}/tasks", headers={"A2A-Version": "1.0"})
            assert ok_rest.status_code == 200

            rpc_payload = {
                "jsonrpc": "2.0",
                "id": "version-check",
                "method": "ListTasks",
                "params": {},
            }
            bad_rpc = await http.post(
                base,
                json=rpc_payload,
                headers={"A2A-Version": "99.0"},
            )
            assert bad_rpc.status_code == 200
            rpc_error = bad_rpc.json()["error"]
            assert rpc_error["code"] == -32009
            assert bad_rpc.json()["id"] == "version-check"

            ok_rpc = await http.post(
                base,
                json=rpc_payload,
                headers={"A2A-Version": "1.0"},
            )
            assert ok_rpc.status_code == 200
            assert "result" in ok_rpc.json()


@pytest.mark.asyncio
async def test_rest_decode_errors_use_a2a_envelope():
    agent = _agent()
    async with _harness(agent) as (_service, client, _extension):
        base = f"{client.base_url}/a2a"
        headers = {
            "Authorization": "Bearer secret",
            "A2A-Version": "1.0",
        }
        async with httpx2.AsyncClient(headers=headers) as http:
            bad_query = await http.get(
                f"{base}/tasks",
                params={"pageSize": "abc"},
            )
            assert bad_query.status_code == 400
            assert bad_query.headers["content-type"].startswith("application/a2a+json")
            query_error = bad_query.json()["error"]
            assert query_error["code"] == 400
            assert query_error["status"] == "INVALID_ARGUMENT"
            assert query_error["details"][0]["reason"] == "INVALID_PARAMS"

            duplicate_query = await http.get(
                f"{base}/tasks",
                params=[("pageSize", "1"), ("pageSize", "2")],
            )
            assert duplicate_query.status_code == 400
            assert duplicate_query.headers["content-type"].startswith(
                "application/a2a+json"
            )
            duplicate_error = duplicate_query.json()["error"]
            assert duplicate_error["code"] == 400
            assert duplicate_error["status"] == "INVALID_ARGUMENT"
            assert duplicate_error["details"][0]["reason"] == "INVALID_PARAMS"

            duplicate_history = await http.get(
                f"{base}/tasks/missing",
                params=[("historyLength", "1"), ("historyLength", "2")],
            )
            assert duplicate_history.status_code == 400
            assert duplicate_history.headers["content-type"].startswith(
                "application/a2a+json"
            )
            assert (
                duplicate_history.json()["error"]["details"][0]["reason"]
                == "INVALID_PARAMS"
            )

            bad_history = await http.get(
                f"{base}/tasks/missing",
                params={"historyLength": "abc"},
            )
            assert bad_history.status_code == 400
            assert (
                bad_history.json()["error"]["details"][0]["reason"] == "INVALID_PARAMS"
            )

            duplicate_subscribe = await http.get(
                f"{base}/tasks/missing:subscribe",
                params=[("historyLength", "1"), ("historyLength", "2")],
            )
            assert duplicate_subscribe.status_code == 400
            assert duplicate_subscribe.headers["content-type"].startswith(
                "application/a2a+json"
            )
            assert (
                duplicate_subscribe.json()["error"]["details"][0]["reason"]
                == "INVALID_PARAMS"
            )

            missing_subscribe = await http.get(f"{base}/tasks/missing:subscribe")
            assert missing_subscribe.status_code == 404
            assert (
                missing_subscribe.json()["error"]["details"][0]["reason"]
                == "TASK_NOT_FOUND"
            )

            fields_64 = [(f"k{index}", str(index)) for index in range(64)]
            accepted = await http.get(f"{base}/tasks", params=fields_64)
            assert accepted.status_code == 200
            too_many = await http.get(
                f"{base}/tasks",
                params=[*fields_64, ("extra", "1")],
            )
            assert too_many.status_code == 400
            assert too_many.headers["content-type"].startswith("application/a2a+json")
            limit_error = too_many.json()["error"]
            assert limit_error["code"] == 400
            assert limit_error["status"] == "INVALID_ARGUMENT"
            assert limit_error["details"][0]["reason"] == "INVALID_REQUEST"

            too_many_subscribe = await http.get(
                f"{base}/tasks/missing:subscribe",
                params=[*fields_64, ("extra", "1")],
            )
            assert too_many_subscribe.status_code == 400
            assert too_many_subscribe.headers["content-type"].startswith(
                "application/a2a+json"
            )
            assert (
                too_many_subscribe.json()["error"]["details"][0]["reason"]
                == "INVALID_REQUEST"
            )

            bad_json = await http.post(
                f"{base}/message:send",
                content=b"{not-json",
                headers={"content-type": "application/a2a+json"},
            )
            assert bad_json.status_code == 400
            assert bad_json.headers["content-type"].startswith("application/a2a+json")
            json_error = bad_json.json()["error"]
            assert json_error["code"] == 400
            assert json_error["status"] == "INVALID_ARGUMENT"
            assert json_error["details"][0]["reason"] == "INVALID_REQUEST"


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
        with pytest.raises(A2AError) as conflict:
            await client.send_message(
                "different input",
                context_id=first.context_id,
                message_id="message-1",
            )
        assert conflict.value.code == INVALID_PARAMS

        second = await client.send_message("again", context_id=first.context_id)
        assert second.id != first.id
        assert second.context_id == first.context_id

        listed = await client.list_tasks(context_id=first.context_id)
        assert listed.total_size == 2
        assert {task.id for task in listed.tasks} == {first.id, second.id}


@pytest.mark.asyncio
async def test_idempotency_retries_first_send_without_context():
    agent = _agent()
    async with _harness(agent) as (_service, client, _extension):
        first = await client.send_message("hello", message_id="message-no-context")
        retry = await client.send_message("hello", message_id="message-no-context")
        assert retry.id == first.id
        assert retry.context_id == first.context_id
        with pytest.raises(A2AError) as conflict:
            await client.send_message(
                "different input",
                message_id="message-no-context",
            )
        assert conflict.value.code == INVALID_PARAMS


@pytest.mark.asyncio
async def test_stream_disconnect_finalizes_task_and_subscribe_reconciles():
    started = asyncio.Event()
    release = asyncio.Event()
    agent = _agent()

    async def delayed(*_args, **_kwargs):
        started.set()
        await release.wait()
        return _response("finished after disconnect")

    agent.generator.aforward = AsyncMock(side_effect=delayed)
    async with _harness(agent) as (service, client, _extension):
        stream = client.stream_message("slow", message_id="disconnect-1")
        first = await anext(stream)
        assert first.task is not None
        task_id = first.task.id
        context_id = first.task.context_id
        await asyncio.wait_for(started.wait(), timeout=2)
        await stream.aclose()
        release.set()
        await asyncio.wait_for(
            service.wait(f"a2a:{context_id}", "disconnect-1"),
            timeout=2,
        )

        async def collect_subscription():
            return [event async for event in client.subscribe(task_id)]

        subscribed = await asyncio.wait_for(collect_subscription(), timeout=2)
        assert subscribed
        final_event = subscribed[-1]
        if final_event.task is not None:
            final_task = final_event.task
        else:
            final_task = await client.get_task(task_id)
        assert final_task.status.state == TaskState.COMPLETED
        assert "finished after disconnect" in get_task_text(final_task)

        fetched = await client.get_task(task_id)
        assert fetched.status.state == TaskState.COMPLETED
        assert "finished after disconnect" in get_task_text(fetched)


@pytest.mark.asyncio
async def test_get_task_reconciles_stale_working_record():
    agent = _agent()
    async with _harness(agent) as (_service, client, extension):
        task = await client.send_message("hello", message_id="reconcile-1")
        stale = Task(
            id=task.id,
            context_id=task.context_id,
            status=TaskStatus(
                state=TaskState.WORKING,
                timestamp=task.status.timestamp,
            ),
            history=task.history[:1],
        )
        extension._store_instance().save(
            stale,
            thread_id=f"a2a:{task.context_id}",
            run_id=task.id,
            request_id="reconcile-1",
            request_text="hello",
        )
        fetched = await client.get_task(task.id)
        assert fetched.status.state == TaskState.COMPLETED
        assert get_task_text(fetched) == "hello from agent"


def _card_payload(url):
    return {
        "name": "remote",
        "description": "remote agent",
        "version": "1.0",
        "supportedInterfaces": [
            {
                "url": url,
                "protocolBinding": "JSONRPC",
                "protocolVersion": "1.0",
            }
        ],
        "capabilities": {
            "streaming": True,
            "pushNotifications": False,
            "extendedAgentCard": False,
        },
        "defaultInputModes": ["text/plain"],
        "defaultOutputModes": ["text/plain"],
        "skills": [],
    }


@pytest.mark.asyncio
async def test_discover_restricts_credentials_to_same_origin():
    async def discover(advertised_url, **kwargs):
        transport = httpx2.MockTransport(
            lambda _request: httpx2.Response(
                200,
                json=_card_payload(advertised_url),
            )
        )
        async with httpx2.AsyncClient(transport=transport) as http:
            return await A2AClient.discover(
                "https://agent.example",
                client=http,
                **kwargs,
            )

    same_origin = await discover(
        "https://agent.example:443/a2a",
        token="secret",
        headers={"X-API-Key": "secret"},
    )
    assert same_origin.rpc_url == "https://agent.example:443/a2a"
    assert same_origin.token == "secret"

    with pytest.raises(A2AClientError, match="different origin"):
        await discover("https://other.example/a2a", token="secret")
    with pytest.raises(A2AClientError, match="downgraded"):
        await discover("http://agent.example/a2a", token="secret")

    no_credentials = await discover("https://other.example/a2a")
    assert no_credentials.rpc_url == "https://other.example/a2a"
    assert no_credentials.token is None

    allowed = await discover(
        "https://other.example/a2a",
        token="secret",
        allow_cross_origin=True,
    )
    assert allowed.rpc_url == "https://other.example/a2a"
    assert allowed.token == "secret"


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
    assert info.factory == "msgflux_a2a.protocols.a2a.extension:A2AExtension"
    extension = catalog.create("a2a")
    assert isinstance(extension, A2AExtension)
    assert extension.name == "a2a"


@pytest.mark.asyncio
async def test_harness_auth_isolates_tasks_contexts_and_admin_api(tmp_path):
    def agent_factory(_thread_id):
        return AgentSession(_agent("hello"))

    extension_kwargs = {
        "tokens": {
            "harness-a": "token-a",
            "harness-b": "token-b",
        },
        "store_path": str(tmp_path / "a2a-isolation.sqlite3"),
    }
    async with _harness(
        agent_factory=agent_factory,
        extension_kwargs=extension_kwargs,
    ) as (_service, admin_client, _extension):
        card = await admin_client.get_agent_card()
        assert card.security_schemes == {
            "bearerAuth": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}
        }
        assert card.security_requirements == [{"schemes": {"bearerAuth": {"list": []}}}]
        async with httpx2.AsyncClient() as anonymous:
            public_card = await anonymous.get(
                f"{admin_client.base_url}/.well-known/agent-card.json"
            )
            assert public_card.status_code == 200
            assert "token-a" not in public_card.text
            assert "secret" not in public_card.text

        harness_a = await A2AClient.discover(admin_client.base_url, token="token-a")
        harness_b = await A2AClient.discover(admin_client.base_url, token="token-b")
        try:
            task_a = await harness_a.send_message(
                "hello", message_id="harness-a-message"
            )
            task_b = await harness_b.send_message(
                "hello", message_id="harness-b-message"
            )
            assert task_a.id != task_b.id
            assert task_a.status.state == TaskState.COMPLETED
            assert task_b.status.state == TaskState.COMPLETED

            with pytest.raises(A2AError) as missing:
                await harness_b.get_task(task_a.id)
            assert missing.value.code == TASK_NOT_FOUND

            listed_b = await harness_b.list_tasks()
            assert listed_b.total_size == 1
            assert listed_b.tasks[0].id == task_b.id
            listed_a_context = await harness_b.list_tasks(context_id=task_a.context_id)
            assert listed_a_context.total_size == 0
            assert listed_a_context.tasks == []
            listed_a = await harness_a.list_tasks()
            assert {task.id for task in listed_a.tasks} == {task_a.id}

            with pytest.raises(A2AError) as cancel_error:
                await harness_b.cancel_task(task_a.id)
            assert cancel_error.value.code == TASK_NOT_FOUND

            with pytest.raises(A2AError) as subscribe_error:
                await harness_b._rpc("SubscribeToTask", {"id": task_a.id})
            assert subscribe_error.value.code == TASK_NOT_FOUND

            with pytest.raises(A2AError) as context_error:
                await harness_b.send_message(
                    "hello",
                    context_id=task_a.context_id,
                    message_id="harness-b-intrusion",
                )
            assert context_error.value.code == INVALID_PARAMS

            rest_headers = {
                "Authorization": "Bearer token-b",
                "A2A-Version": "1.0",
            }
            async with httpx2.AsyncClient(headers=rest_headers) as http:
                rest_get = await http.get(
                    f"{admin_client.base_url}/a2a/tasks/{task_a.id}"
                )
                assert rest_get.status_code == 404
                assert (
                    rest_get.json()["error"]["details"][0]["reason"] == "TASK_NOT_FOUND"
                )
                rest_cancel = await http.post(
                    f"{admin_client.base_url}/a2a/tasks/{task_a.id}:cancel"
                )
                assert rest_cancel.status_code == 404
                assert (
                    rest_cancel.json()["error"]["details"][0]["reason"]
                    == "TASK_NOT_FOUND"
                )
                rest_subscribe = await http.post(
                    f"{admin_client.base_url}/a2a/tasks/{task_a.id}:subscribe"
                )
                assert rest_subscribe.status_code == 404
                assert (
                    rest_subscribe.json()["error"]["details"][0]["reason"]
                    == "TASK_NOT_FOUND"
                )
                rest_subscribe_get = await http.get(
                    f"{admin_client.base_url}/a2a/tasks/{task_a.id}:subscribe"
                )
                assert rest_subscribe_get.status_code == 404
                rest_intrude = await http.post(
                    f"{admin_client.base_url}/a2a/message:send",
                    json={
                        "message": {
                            "messageId": "rest-intrusion",
                            "contextId": task_a.context_id,
                            "role": "ROLE_USER",
                            "parts": [{"text": "hello"}],
                        }
                    },
                )
                assert rest_intrude.status_code == 400
                assert (
                    rest_intrude.json()["error"]["details"][0]["reason"]
                    == "INVALID_PARAMS"
                )
                rest_list = await http.get(f"{admin_client.base_url}/a2a/tasks")
                assert rest_list.status_code == 200
                assert {item["id"] for item in rest_list.json()["tasks"]} == {task_b.id}

            with pytest.raises(A2AClientError):
                await admin_client.list_tasks()

            async with httpx2.AsyncClient(
                headers={"Authorization": "Bearer token-a"}
            ) as http:
                denied = await http.get(f"{admin_client.base_url}/v1/agents")
                assert denied.status_code == 401
            async with httpx2.AsyncClient(
                headers={"Authorization": "Bearer secret"}
            ) as http:
                native = await http.get(f"{admin_client.base_url}/v1/agents")
                assert native.status_code == 200
                assert native.json() == {"agents": ["main"]}
        finally:
            await harness_a.close()
            await harness_b.close()


@pytest.mark.parametrize("store_path", [None, "", "   ", ":memory:"])
def test_multi_harness_requires_persistent_store_path(store_path):
    kwargs = {"tokens": {"harness-a": "token-a"}}
    if store_path is not None:
        kwargs["store_path"] = store_path
    with pytest.raises(ValueError, match="store_path"):
        A2AExtension(agent_id="main", **kwargs)


@pytest.mark.asyncio
async def test_harness_context_ownership_survives_restart(tmp_path):
    store_path = tmp_path / "a2a-restart.sqlite3"
    extension_kwargs = {
        "tokens": {"harness-a": "token-a", "harness-b": "token-b"},
        "store_path": str(store_path),
    }

    def agent_factory(_thread_id):
        return AgentSession(_agent("hello"))

    async with _harness(
        agent_factory=agent_factory,
        extension_kwargs=extension_kwargs,
    ) as (_service, admin_client, _extension):
        harness_a = await A2AClient.discover(admin_client.base_url, token="token-a")
        try:
            task = await harness_a.send_message("hello", message_id="restart-context-1")
            assert task.status.state == TaskState.COMPLETED
        finally:
            await harness_a.close()

    async with _harness(
        agent_factory=agent_factory,
        extension_kwargs=extension_kwargs,
    ) as (_service, admin_client, _extension):
        harness_a = await A2AClient.discover(admin_client.base_url, token="token-a")
        harness_b = await A2AClient.discover(admin_client.base_url, token="token-b")
        try:
            with pytest.raises(A2AError) as context_error:
                await harness_b.send_message(
                    "intrude",
                    context_id=task.context_id,
                    message_id="restart-context-intrude",
                )
            assert context_error.value.code == INVALID_PARAMS
            listed_b = await harness_b.list_tasks(context_id=task.context_id)
            assert listed_b.total_size == 0
            with pytest.raises(A2AError) as get_error:
                await harness_b.get_task(task.id)
            assert get_error.value.code == TASK_NOT_FOUND

            resumed = await harness_a.send_message(
                "follow-up",
                context_id=task.context_id,
                message_id="restart-context-2",
            )
            assert resumed.context_id == task.context_id
            assert resumed.id != task.id
            fetched = await harness_a.get_task(task.id)
            assert fetched.status.state == TaskState.COMPLETED
        finally:
            await harness_a.close()
            await harness_b.close()


@pytest.mark.asyncio
async def test_harness_token_rotation_preserves_task_ownership(tmp_path):
    store_path = tmp_path / "a2a-auth.sqlite3"

    def agent_factory(_thread_id):
        return AgentSession(_agent("hello"))

    async with _harness(
        agent_factory=agent_factory,
        extension_kwargs={
            "tokens": {"harness-a": "old-token"},
            "store_path": str(store_path),
        },
    ) as (_service, admin_client, _extension):
        old_client = await A2AClient.discover(admin_client.base_url, token="old-token")
        try:
            task = await old_client.send_message("hello", message_id="rotate-1")
        finally:
            await old_client.close()

    async with _harness(
        agent_factory=agent_factory,
        extension_kwargs={
            "tokens": {"harness-a": "new-token"},
            "store_path": str(store_path),
        },
    ) as (_service, admin_client, _extension):
        old_client = await A2AClient.discover(admin_client.base_url, token="old-token")
        try:
            with pytest.raises(A2AClientError):
                await old_client.list_tasks()
        finally:
            await old_client.close()

        new_client = await A2AClient.discover(admin_client.base_url, token="new-token")
        try:
            persisted = await new_client.get_task(task.id)
            assert persisted.status.state == TaskState.COMPLETED
            assert get_task_text(persisted) == "hello"
        finally:
            await new_client.close()


def test_task_store_scopes_principals_and_contexts(tmp_path):
    store = SQLiteTaskStore(tmp_path / "a2a-principals.sqlite3")
    try:
        task = Task(
            id="task-principal",
            context_id="shared-context",
            status=TaskStatus(state=TaskState.COMPLETED),
        )
        record = store.save(
            task,
            thread_id="a2a:shared-context",
            run_id="task-principal",
            request_id="message-principal",
            principal="harness-a",
        )
        assert record.principal == "harness-a"
        assert store.get(task.id, principal="harness-a") is not None
        assert store.get(task.id, principal="harness-b") is None
        assert (
            store.get_by_request(
                "a2a:shared-context",
                "message-principal",
                principal="harness-b",
            )
            is None
        )
        assert (
            store.get_by_request_id(
                "message-principal",
                principal="harness-b",
            )
            is None
        )
        assert store.list_records(principal="harness-b") == []
        assert store.claim_context("shared-context", "harness-a") is True
        assert store.claim_context("shared-context", "harness-b") is False
    finally:
        store.close()


@pytest.mark.asyncio
async def test_message_id_replay_lookup_is_scoped_by_principal(tmp_path):
    def agent_factory(_thread_id):
        return AgentSession(_agent("hello"))

    async with _harness(
        agent_factory=agent_factory,
        extension_kwargs={
            "tokens": {"harness-a": "token-a", "harness-b": "token-b"},
            "store_path": str(tmp_path / "a2a-replay.sqlite3"),
        },
    ) as (_service, admin_client, _extension):
        harness_a = await A2AClient.discover(admin_client.base_url, token="token-a")
        harness_b = await A2AClient.discover(admin_client.base_url, token="token-b")
        try:
            task_a = await harness_a.send_message("hello", message_id="shared-id")
            task_b = await harness_b.send_message("hello", message_id="shared-id")
            assert task_a.id != task_b.id
            assert task_a.context_id != task_b.context_id
            replay_a = await harness_a.send_message("hello", message_id="shared-id")
            assert replay_a.id == task_a.id
            with pytest.raises(A2AError) as conflict_b:
                await harness_b.send_message("different", message_id="shared-id")
            assert conflict_b.value.code == INVALID_PARAMS
        finally:
            await harness_a.close()
            await harness_b.close()


@pytest.mark.asyncio
async def test_private_agent_card_requires_harness_token(tmp_path):
    def agent_factory(_thread_id):
        return AgentSession(_agent("hello"))

    async with _harness(
        agent_factory=agent_factory,
        extension_kwargs={
            "tokens": {"harness-a": "token-a"},
            "public_card": False,
            "store_path": str(tmp_path / "a2a-private-card.sqlite3"),
        },
        client_token="token-a",
    ) as (_service, _admin_client, _extension):
        base_url = _admin_client.base_url
        async with httpx2.AsyncClient() as anonymous:
            denied = await anonymous.get(f"{base_url}/.well-known/agent-card.json")
            assert denied.status_code == 401
            allowed = await anonymous.get(
                f"{base_url}/.well-known/agent-card.json",
                headers={"Authorization": "Bearer token-a"},
            )
            assert allowed.status_code == 200
            assert allowed.json()["securityRequirements"] == [
                {"schemes": {"bearerAuth": {"list": []}}}
            ]


@pytest.mark.parametrize(
    "public_url",
    [
        "http://agent.example",
        "ftp://agent.example",
        "https://user:pass@agent.example",
        "https://agent.example?tenant=1",
        "https://agent.example#frag",
        "not-a-url",
        "https://agent.example:0",
    ],
)
def test_extension_rejects_insecure_or_malformed_public_url(public_url):
    with pytest.raises(ValueError):
        A2AExtension(agent_id="main", public_url=public_url)


def test_extension_accepts_loopback_http_and_remote_https_public_urls():
    local = A2AExtension(agent_id="main", public_url="http://127.0.0.1:8765/")
    assert local.public_url == "http://127.0.0.1:8765"
    remote = A2AExtension(agent_id="main", public_url="https://agent.example/a2a/")
    assert remote.public_url == "https://agent.example/a2a"


def test_harness_token_auth_validation_and_header_parsing():
    with pytest.raises(ValueError, match="tokens"):
        HarnessTokenAuth({})
    with pytest.raises(ValueError, match="unique"):
        HarnessTokenAuth({"harness-a": "same", "harness-b": "same"})
    with pytest.raises(ValueError, match="whitespace"):
        HarnessTokenAuth({"harness-a": "token with space"})
    with pytest.raises(ValueError, match="non-empty"):
        HarnessTokenAuth({"harness-a": "token-a", "": "token-b"})
    with pytest.raises(ValueError, match="reserved"):
        HarnessTokenAuth({"service": "token-service"})

    auth = HarnessTokenAuth({"harness-a": "token-a"})
    assert auth.authenticate({b"authorization": b"Bearer token-a"}).id == "harness-a"
    assert auth.authenticate({b"authorization": b"bearer token-a"}).id == "harness-a"
    assert auth.authenticate({b"authorization": b"Bearer  token-a"}) is None
    assert auth.authenticate({b"authorization": b"Bearer token-a "}) is None
    assert auth.authenticate({b"authorization": b"Bearer token-a extra"}) is None
    assert auth.authenticate({b"authorization": b"Basic token-a"}) is None
    assert auth.authenticate({}) is None


def test_store_migrates_pre_principal_schema(tmp_path):
    import msgspec

    path = tmp_path / "a2a-pre-principal.sqlite3"
    task = Task(
        id="pre-principal",
        context_id="pre-context",
        status=TaskStatus(state=TaskState.COMPLETED),
    )
    connection = sqlite3.connect(path)
    try:
        connection.executescript(
            """
            CREATE TABLE a2a_tasks (
                task_id TEXT PRIMARY KEY,
                context_id TEXT NOT NULL,
                thread_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                request_id TEXT NOT NULL,
                status TEXT NOT NULL,
                task_json TEXT NOT NULL,
                request_hash TEXT NOT NULL DEFAULT '',
                updated_at REAL NOT NULL
            );
            CREATE INDEX a2a_tasks_request
                ON a2a_tasks(thread_id, request_id);
            CREATE INDEX a2a_tasks_request_id
                ON a2a_tasks(request_id);
            CREATE INDEX a2a_tasks_context
                ON a2a_tasks(context_id, updated_at DESC);
            """
        )
        connection.execute(
            "INSERT INTO a2a_tasks VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                task.id,
                task.context_id,
                f"a2a:{task.context_id}",
                task.id,
                "pre-message",
                task.status.state,
                msgspec.json.encode(task).decode("utf-8"),
                "request-hash",
                1.0,
            ),
        )
        connection.commit()
    finally:
        connection.close()

    store = SQLiteTaskStore(path)
    try:
        record = store.get(task.id, principal="service")
        assert record is not None
        assert record.principal == "service"
        assert record.request_hash == "request-hash"
        assert store.list_records(principal="service") == [record]
        assert store.claim_context("pre-context", "service") is True
    finally:
        store.close()


def test_store_preserves_legacy_tasks_for_service_and_owner_immutable(tmp_path):
    path = tmp_path / "a2a-legacy.sqlite3"
    store = SQLiteTaskStore(path)
    task = Task(
        id="legacy-task",
        context_id="legacy-context",
        status=TaskStatus(state=TaskState.COMPLETED),
    )
    store.save(
        task,
        thread_id="a2a:legacy-context",
        run_id="legacy-task",
        request_id="legacy-message",
    )
    store.close()

    reopened = SQLiteTaskStore(path)
    try:
        record = reopened.get("legacy-task", principal="service")
        assert record is not None
        assert record.principal == "service"
        assert reopened.get("legacy-task", principal="harness-a") is None
        assert reopened.claim_context("legacy-context", "harness-a") is False
        assert reopened.claim_context("legacy-context", "service") is True
        with pytest.raises(ValueError, match="reserved"):
            HarnessTokenAuth({"service": "token-service"})
        with pytest.raises(ValueError, match="reserved"):
            A2AExtension(
                agent_id="main",
                tokens={"service": "token-service"},
                store_path=str(path),
            )

        saved = reopened.save(
            task,
            thread_id="a2a:legacy-context",
            run_id="legacy-task",
            request_id="legacy-message",
            principal="harness-a",
        )
        assert saved.principal == "service"
        assert reopened.get("legacy-task", principal="harness-a") is None
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_owned_client_ignores_ambient_proxy_and_redirects():
    client = A2AClient("http://127.0.0.1:1")
    try:
        http = client._http()
        assert http.trust_env is False
        assert http.follow_redirects is False
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_stream_enforces_max_event_size():
    event = (
        b'data: {"jsonrpc":"2.0","id":1,"result":{"statusUpdate":'
        b'{"taskId":"t","contextId":"c","status":'
        b'{"state":"TASK_STATE_WORKING"}}}}\n\n'
    )

    def handler(_request):
        return httpx2.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=event,
        )

    async with httpx2.AsyncClient(transport=httpx2.MockTransport(handler)) as http:
        client = A2AClient(
            "https://agent.example",
            token="secret",
            max_event_size=32,
            client=http,
        )
        with pytest.raises(A2AClientError, match="stream failed"):
            async for _event in client.stream_message("hello"):
                pass


def test_client_validates_max_event_size():
    with pytest.raises(ValueError, match="max_event_size"):
        A2AClient("http://example.test", max_event_size=0)
    with pytest.raises(ValueError, match="max_event_size"):
        A2AClient("http://example.test", max_event_size=True)  # type: ignore[arg-type]
    client = A2AClient("http://example.test")
    assert client.max_event_size == 16 * 1024 * 1024
    unlimited = A2AClient("http://example.test", max_event_size=None)
    assert unlimited.max_event_size is None
