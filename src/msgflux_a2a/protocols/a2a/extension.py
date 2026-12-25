"""A2A service extension for msgflux AgentService HTTP hosts."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import msgspec
from msgflux.runtime.service import (
    ServiceBusyError,
    ServiceConflictError,
    ServiceRecoveryRequiredError,
)
from msgflux.runtime.service.extensions import ServiceExtension
from msgflux.runtime.service.http import (
    PUBLIC_ROUTE_AUTH,
    AuthIdentity,
    EventStream,
    Response,
)
from msgflux.utils.time import parse_utc_timestamp, utc_now_isoformat

from msgflux_a2a.protocols.a2a.auth import HarnessTokenAuth
from msgflux_a2a.protocols.a2a.codec import (
    JsonRpcRequest,
    encode_json,
    rpc_error,
    rpc_result,
    sse_frame,
)
from msgflux_a2a.protocols.a2a.errors import (
    CONTENT_TYPE_NOT_SUPPORTED,
    EXTENDED_AGENT_CARD_NOT_CONFIGURED,
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    PUSH_NOTIFICATION_NOT_SUPPORTED,
    TASK_NOT_CANCELABLE,
    TASK_NOT_FOUND,
    UNSUPPORTED_OPERATION,
    VERSION_NOT_SUPPORTED,
    A2AError,
)
from msgflux_a2a.protocols.a2a.rest import (
    RestRequest,
    parse_rest_query,
    rest_error_frame,
    rest_error_response,
    rest_response,
)
from msgflux_a2a.protocols.a2a.store import (
    SQLiteTaskStore,
    TaskRecord,
    request_text_hash,
)
from msgflux_a2a.protocols.a2a.types import (
    A2A_VERSION,
    AGENT_CARD_WELL_KNOWN_PATH,
    INTERRUPTED_TASK_STATES,
    TERMINAL_TASK_STATES,
    AgentCapabilities,
    AgentCard,
    AgentInterface,
    AgentSkill,
    Artifact,
    CancelTaskRequest,
    GetTaskRequest,
    ListTasksRequest,
    ListTasksResponse,
    Message,
    Role,
    SendMessageRequest,
    SendMessageResponse,
    StreamResponse,
    SubscribeToTaskRequest,
    Task,
    TaskArtifactUpdateEvent,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
    get_message_text,
    get_task_text,
    new_text_message,
    new_text_part,
    wire,
)

logger = logging.getLogger(__name__)

_STATE_MAP = {
    "accepted": TaskState.SUBMITTED,
    "running": TaskState.WORKING,
    "completed": TaskState.COMPLETED,
    "failed": TaskState.FAILED,
    "interrupted": TaskState.CANCELED,
    "paused": TaskState.INPUT_REQUIRED,
}
_STATE_MAP.update({value: value for value in _STATE_MAP.values()})
SETTLED_TASK_STATES = TERMINAL_TASK_STATES | INTERRUPTED_TASK_STATES


def _task_action(value: str) -> tuple[str, str | None]:
    for suffix in (":cancel", ":subscribe"):
        if value.endswith(suffix):
            return value[: -len(suffix)], suffix[1:]
    return value, None


def _query_int(value: str | None, name: str) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError) as error:
        raise A2AError(INVALID_PARAMS, f"`{name}` must be an integer") from error


def _query_bool(value: str | None, name: str) -> bool | None:
    if value is None:
        return None
    lowered = value.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    raise A2AError(INVALID_PARAMS, f"`{name}` must be a boolean")


def _require_persistent_store_path(store_path: str | None) -> None:
    if store_path is None:
        raise ValueError(
            "`store_path` must be a persistent SQLite file when `tokens` is configured"
        )
    if isinstance(store_path, str) and not store_path.strip():
        raise ValueError(
            "`store_path` must be a persistent SQLite file when `tokens` is configured"
        )
    if str(store_path).strip() == ":memory:":
        raise ValueError(
            "`store_path` must be a persistent SQLite file when `tokens` is configured"
        )


def _validate_public_url(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("`public_url` must be a non-empty HTTP(S) URL")
    if any(character.isspace() for character in value):
        raise ValueError("`public_url` must not contain whitespace")
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError as error:
        raise ValueError("`public_url` must be a valid HTTP(S) URL") from error
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or (port is not None and port == 0)
    ):
        raise ValueError(
            "`public_url` must be an absolute HTTP(S) URL without credentials, "
            "query, or fragment"
        )
    if parsed.scheme == "http" and parsed.hostname.lower() not in {
        "localhost",
        "127.0.0.1",
        "::1",
    }:
        raise ValueError("`public_url` must use HTTPS for non-loopback hosts")
    return value.rstrip("/")


def _convert_params(params: dict[str, Any] | None, type_: Any) -> Any:
    try:
        return msgspec.convert(params or {}, type=type_, strict=False)
    except (msgspec.ValidationError, TypeError, ValueError) as error:
        raise A2AError(INVALID_PARAMS, str(error)) from error


def _service_error(error: Exception) -> A2AError:
    if isinstance(error, (ServiceConflictError, ValueError)):
        return A2AError(INVALID_PARAMS, str(error))
    if isinstance(error, ServiceBusyError):
        return A2AError(INTERNAL_ERROR, str(error))
    if isinstance(error, ServiceRecoveryRequiredError):
        return A2AError(INTERNAL_ERROR, str(error))
    return A2AError(INTERNAL_ERROR, str(error))


def _project_task(
    task: Task,
    *,
    history_length: int | None = None,
    include_artifacts: bool = True,
) -> Task:
    history = list(task.history)
    if history_length is not None:
        if history_length < 0:
            raise A2AError(INVALID_PARAMS, "`history_length` must be non-negative")
        history = history[-history_length:] if history_length else []
    artifacts = list(task.artifacts) if include_artifacts else []
    return Task(
        id=task.id,
        context_id=task.context_id,
        status=task.status,
        artifacts=artifacts,
        history=history,
        metadata=task.metadata,
    )


class _PreparedMessage(msgspec.Struct):
    text: str
    message: Message
    context_id: str
    task_id: str
    request_id: str
    thread_id: str
    principal: str
    existing: TaskRecord | None = None


class A2AExtension(ServiceExtension):
    """Expose one registered msgflux Agent through A2A 1.0 JSON-RPC and REST.

    The extension is opt-in through the msgflux service extension mechanism.
    It supports text messages, SendMessage, streaming SendStreamingMessage,
    GetTask, ListTasks, CancelTask, and SubscribeToTask over JSON-RPC/SSE and
    the HTTP+JSON/REST binding.
    """

    def __init__(
        self,
        *,
        agent_id: str | None = None,
        rpc_path: str = "/a2a",
        rest_path: str | None = None,
        store_path: str | None = None,
        name: str | None = None,
        description: str | None = None,
        version: str = "0.1.0",
        public_url: str | None = None,
        skills: list[dict[str, Any]] | None = None,
        tokens: dict[str, str] | None = None,
        public_card: bool = True,
    ) -> None:
        self.name = "a2a"
        if not isinstance(rpc_path, str) or not rpc_path.startswith("/"):
            raise ValueError("`rpc_path` must be an absolute path starting with '/'")
        if rest_path is None:
            rest_path = rpc_path
        if not isinstance(rest_path, str) or not rest_path.startswith("/"):
            raise ValueError("`rest_path` must be an absolute path starting with '/'")
        self.agent_id = agent_id
        self.rpc_path = rpc_path.rstrip("/") or "/"
        self.rest_path = rest_path.rstrip("/") or "/"
        self.store_path = store_path
        self.display_name = name
        self.description = description
        self.version = version
        self.public_url = _validate_public_url(public_url)
        self.skills = skills
        if not isinstance(public_card, bool):
            raise TypeError("`public_card` must be a boolean")
        self._token_auth = HarnessTokenAuth(tokens) if tokens is not None else None
        if self._token_auth is not None:
            _require_persistent_store_path(store_path)
        self.public_card = public_card
        self.service = None
        self._store: SQLiteTaskStore | None = None
        self._finalizers: dict[str, asyncio.Task[Task]] = {}
        self._closed = False

    def on_register(self, service) -> None:
        if self.agent_id is None:
            self.agent_id = service.default_agent
        if not self.agent_id:
            raise ValueError("A2A extension requires `agent_id` or a default agent")
        if self.agent_id not in service.agents():
            raise ValueError(f"Unknown Agent {self.agent_id!r} for A2A extension")
        self.service = service
        self._store = SQLiteTaskStore(self.store_path or ":memory:")
        self._finalizers = {}

    async def on_startup(self) -> None:
        return None

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        finalizers = tuple(self._finalizers.values())
        self._finalizers.clear()
        for finalizer in finalizers:
            finalizer.cancel()
        if finalizers:
            await asyncio.gather(*finalizers, return_exceptions=True)
        if self._store is not None:
            self._store.close()
            self._store = None
        self.service = None

    def _thread_id(self, context_id: str) -> str:
        return f"a2a:{context_id}"

    def _store_instance(self) -> SQLiteTaskStore:
        if self._store is None:
            raise RuntimeError("A2A extension is not registered on an AgentService")
        return self._store

    async def _read_receipt(self, record: TaskRecord):
        try:
            return await asyncio.to_thread(
                self.service.receipt,
                record.thread_id,
                record.request_id,
            )
        except (AttributeError, KeyError):
            try:
                return await asyncio.to_thread(
                    self.service.receipt_for_run,
                    record.thread_id,
                    record.run_id,
                )
            except (AttributeError, KeyError):
                return None

    def _finalizer_done(self, task_id: str, task: asyncio.Task[Task]) -> None:
        if self._finalizers.get(task_id) is task:
            self._finalizers.pop(task_id, None)
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.warning("A2A task finalizer failed for %s: %s", task_id, error)

    def _ensure_finalizer(self, record: TaskRecord) -> asyncio.Task[Task]:
        task_id = record.task.id
        existing = self._finalizers.get(task_id)
        if existing is not None and not existing.done():
            return existing
        task = asyncio.create_task(self._finalize_run(record))
        self._finalizers[task_id] = task
        task.add_done_callback(
            lambda done, task_id=task_id: self._finalizer_done(task_id, done)
        )
        return task

    def _build_final_task(
        self,
        record: TaskRecord,
        *,
        status: str,
        output: str | None,
        error: str | None,
    ) -> Task:
        task = record.task
        state = _STATE_MAP.get(status, TaskState.WORKING)
        status_message = None
        history = list(task.history)
        if state == TaskState.COMPLETED:
            if output is not None:
                history.append(
                    new_text_message(
                        output,
                        role=Role.AGENT,
                        context_id=task.context_id,
                        task_id=task.id,
                    )
                )
        else:
            text = error or {
                TaskState.FAILED: "Task failed",
                TaskState.CANCELED: "Task canceled",
                TaskState.INPUT_REQUIRED: "Input required",
            }.get(state, "Task updated")
            status_message = new_text_message(
                text,
                role=Role.AGENT,
                context_id=task.context_id,
                task_id=task.id,
            )
            history.append(status_message)
        artifact_id = task.artifacts[0].artifact_id if task.artifacts else uuid4().hex
        artifacts = (
            [
                Artifact(
                    artifact_id=artifact_id,
                    name="response",
                    parts=[new_text_part(output)],
                )
            ]
            if output is not None
            else list(task.artifacts)
        )
        return Task(
            id=task.id,
            context_id=task.context_id,
            status=TaskStatus(
                state=state,
                message=status_message,
                timestamp=utc_now_isoformat(),
            ),
            artifacts=artifacts,
            history=history,
            metadata=task.metadata,
        )

    async def _finalize_run(self, record: TaskRecord) -> Task:
        receipt = None
        try:
            receipt = await self.service.wait(record.thread_id, record.request_id)
        except ServiceRecoveryRequiredError:
            receipt = await self._read_receipt(record)
            if receipt is None or receipt.status in {"accepted", "running"}:
                raise
        latest = self._store_instance().get(record.task.id, principal=record.principal)
        if latest is not None and latest.task.status.state in TERMINAL_TASK_STATES:
            return latest.task
        if latest is not None:
            record = latest
        status = receipt.status if receipt is not None else "failed"
        output = None
        if status == "completed":
            try:
                result = await self.service.run_result(record.thread_id, record.run_id)
                output = result.output
            except Exception:
                logger.debug(
                    "Could not read A2A run result for %s",
                    record.task.id,
                    exc_info=True,
                )
        final_task = self._build_final_task(
            record,
            status=status,
            output=output,
            error=receipt.error if receipt is not None else None,
        )
        self._store_instance().save(
            final_task,
            thread_id=record.thread_id,
            run_id=record.run_id,
            request_id=record.request_id,
            principal=record.principal,
        )
        return final_task

    async def _reconcile_task(self, record: TaskRecord) -> TaskRecord:
        if record.task.status.state in SETTLED_TASK_STATES:
            return record
        receipt = await self._read_receipt(record)
        if receipt is not None and receipt.status not in {"accepted", "running"}:
            finalizer = self._ensure_finalizer(record)
            try:
                await asyncio.shield(finalizer)
            except Exception:
                logger.debug(
                    "A2A task reconciliation failed for %s",
                    record.task.id,
                    exc_info=True,
                )
            updated = self._store_instance().get(
                record.task.id, principal=record.principal
            )
            if updated is not None:
                return updated
        return record

    @staticmethod
    async def _next_watcher_event(watcher):
        try:
            return await watcher.__anext__()
        except StopAsyncIteration:
            return None

    def _build_card(self, headers: dict[bytes, bytes]) -> AgentCard:
        if self.public_url:
            public = self.public_url.rstrip("/")
            origin_base = public
            for route in (self.rpc_path, self.rest_path):
                normalized = route.rstrip("/")
                if normalized and normalized != "/" and public.endswith(normalized):
                    origin_base = public[: -len(normalized)]
                    break
        else:
            host = headers.get(b"host", b"127.0.0.1").decode("latin-1")
            proto = headers.get(b"x-forwarded-proto", b"http").decode("latin-1")
            origin_base = f"{proto}://{host}"
        rpc_url = origin_base + self.rpc_path
        rest_url = origin_base + self.rest_path
        name = self.display_name or self.agent_id or "msgflux-a2a"
        description = self.description or f"msgflux Agent {self.agent_id}"
        skills: list[AgentSkill] = []
        if self.skills:
            for skill in self.skills:
                if isinstance(skill, AgentSkill):
                    skills.append(skill)
                else:
                    skills.append(msgspec.convert(skill, type=AgentSkill, strict=False))
        else:
            skills.append(
                AgentSkill(
                    id=self.agent_id or "agent",
                    name=name,
                    description=description,
                    tags=["msgflux"],
                    input_modes=["text/plain"],
                    output_modes=["text/plain"],
                )
            )
        return AgentCard(
            name=name,
            description=description,
            version=self.version,
            supported_interfaces=[
                AgentInterface(
                    url=rpc_url,
                    protocol_binding="JSONRPC",
                    protocol_version=A2A_VERSION,
                ),
                AgentInterface(
                    url=rest_url,
                    protocol_binding="HTTP+JSON",
                    protocol_version=A2A_VERSION,
                ),
            ],
            capabilities=AgentCapabilities(
                streaming=True,
                push_notifications=False,
                extended_agent_card=False,
            ),
            security_schemes={
                "bearerAuth": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}
            },
            security_requirements=[{"schemes": {"bearerAuth": {"list": []}}}],
            default_input_modes=["text/plain"],
            default_output_modes=["text/plain"],
            skills=skills,
        )

    def register_http(self, router) -> None:  # noqa: C901
        def protected_route(method: str, path: str, **kwargs):
            if self._token_auth is not None:
                kwargs["auth"] = self._token_auth
            return router.route(method, path, **kwargs)

        card_auth = PUBLIC_ROUTE_AUTH if self.public_card else self._token_auth
        card_kwargs = {"auth": card_auth} if card_auth is not None else {}

        @router.route("GET", AGENT_CARD_WELL_KNOWN_PATH, **card_kwargs)
        async def agent_card(headers: dict) -> Response:
            card = self._build_card(headers)
            return Response(
                encode_json(wire(card)),
                headers=((b"cache-control", b"no-cache"),),
            )

        @protected_route("POST", self.rpc_path)
        async def rpc(
            data: JsonRpcRequest,
            headers: dict,
            identity: AuthIdentity,
        ) -> Response | EventStream:
            version_error = self._version_error(headers)
            if version_error is not None:
                return Response(encode_json(rpc_error(data.id, version_error)))
            try:
                return await self._dispatch_rpc(data, identity)
            except A2AError as error:
                return Response(encode_json(rpc_error(data.id, error)))
            except Exception:
                logger.exception("A2A RPC handler failed")
                return Response(
                    encode_json(
                        rpc_error(
                            data.id,
                            A2AError(INTERNAL_ERROR, "Internal error"),
                        )
                    )
                )

        prefix = self.rest_path.rstrip("/")

        def rest_route(suffix: str) -> str:
            return (prefix or "") + suffix

        @protected_route("POST", rest_route("/message:send"))
        async def rest_send(
            headers: dict,
            identity: AuthIdentity,
        ) -> Response | RestRequest:
            error = self._version_error(headers)
            if error is not None:
                return rest_error_response(error)
            return RestRequest(
                lambda data: self._guarded_rest(
                    lambda: self._rest_send(data, identity)
                ),
                headers=headers,
            )

        @protected_route("POST", rest_route("/message:stream"))
        async def rest_stream(
            headers: dict,
            identity: AuthIdentity,
        ) -> Response | RestRequest:
            error = self._version_error(headers)
            if error is not None:
                return rest_error_response(error)
            return RestRequest(
                lambda data: self._guarded_rest(
                    lambda: self._rest_stream_send(data, identity)
                ),
                headers=headers,
            )

        @protected_route("GET", rest_route("/tasks"), raw_query=True)
        async def rest_list_tasks(
            query_string: bytes,
            headers: dict,
            identity: AuthIdentity,
        ) -> Response:
            return await self._guarded_rest(
                lambda: self._rest_list_from_query(query_string, identity),
                headers,
            )

        @protected_route("GET", rest_route("/tasks/{task_id}"), raw_query=True)
        async def rest_get_task(
            task_id: str,
            query_string: bytes,
            headers: dict,
            identity: AuthIdentity,
        ) -> Response | EventStream:
            return await self._guarded_rest(
                lambda: self._rest_get_task_action(task_id, query_string, identity),
                headers,
            )

        @protected_route("POST", rest_route("/tasks/{task_id}"))
        async def rest_task_action(
            task_id: str,
            headers: dict,
            identity: AuthIdentity,
        ) -> Response | EventStream:
            task_id, action = _task_action(task_id)
            if action == "cancel":
                return await self._guarded_rest(
                    lambda: self._rest_cancel(task_id, identity), headers
                )
            if action == "subscribe":
                return await self._guarded_rest(
                    lambda: self._rest_subscribe(task_id, identity), headers
                )
            return rest_error_response(
                A2AError(INVALID_PARAMS, f"Unsupported task action {action!r}")
            )

        @protected_route("POST", rest_route("/tasks/{task_id}/pushNotificationConfigs"))
        async def rest_create_push(task_id: str, headers: dict) -> Response:
            del task_id
            return self._rest_fixed_error(
                A2AError(
                    PUSH_NOTIFICATION_NOT_SUPPORTED,
                    "Push notifications are not supported",
                ),
                headers,
            )

        @protected_route("GET", rest_route("/tasks/{task_id}/pushNotificationConfigs"))
        async def rest_list_push(task_id: str, headers: dict) -> Response:
            del task_id
            return self._rest_fixed_error(
                A2AError(
                    PUSH_NOTIFICATION_NOT_SUPPORTED,
                    "Push notifications are not supported",
                ),
                headers,
            )

        @protected_route(
            "GET", rest_route("/tasks/{task_id}/pushNotificationConfigs/{config_id}")
        )
        async def rest_get_push(
            task_id: str, config_id: str, headers: dict
        ) -> Response:
            del task_id, config_id
            return self._rest_fixed_error(
                A2AError(
                    PUSH_NOTIFICATION_NOT_SUPPORTED,
                    "Push notifications are not supported",
                ),
                headers,
            )

        @protected_route(
            "DELETE",
            rest_route("/tasks/{task_id}/pushNotificationConfigs/{config_id}"),
        )
        async def rest_delete_push(
            task_id: str, config_id: str, headers: dict
        ) -> Response:
            del task_id, config_id
            return self._rest_fixed_error(
                A2AError(
                    PUSH_NOTIFICATION_NOT_SUPPORTED,
                    "Push notifications are not supported",
                ),
                headers,
            )

        @protected_route("GET", rest_route("/extendedAgentCard"))
        async def rest_extended_card(headers: dict) -> Response:
            return self._rest_fixed_error(
                A2AError(
                    EXTENDED_AGENT_CARD_NOT_CONFIGURED,
                    "Extended agent card is not configured",
                ),
                headers,
            )

    @staticmethod
    def _version_error(headers: dict[bytes, bytes]) -> A2AError | None:
        raw = headers.get(b"a2a-version")
        if raw is None:
            return None
        value = raw.decode("latin-1").strip()
        if not value:
            value = "0.3"
        parts = value.split(".")
        if len(parts) == 3 and parts[2].isdigit():
            value = ".".join(parts[:2])
        if value != A2A_VERSION:
            return A2AError(
                VERSION_NOT_SUPPORTED,
                f"A2A version {value!r} is not supported; "
                f"supported version is {A2A_VERSION}",
            )
        return None

    def _rest_fixed_error(
        self, error: A2AError, headers: dict[bytes, bytes]
    ) -> Response:
        return rest_error_response(self._version_error(headers) or error)

    async def _guarded_rest(
        self,
        operation,
        headers: dict[bytes, bytes] | None = None,
    ):
        if headers is not None:
            error = self._version_error(headers)
            if error is not None:
                return rest_error_response(error)
        try:
            return await operation()
        except A2AError as error:
            return rest_error_response(error)
        except Exception:
            logger.exception("A2A REST handler failed")
            return rest_error_response(
                A2AError(INTERNAL_ERROR, "Internal error"),
            )

    async def _rest_send(
        self, data: dict[str, Any], identity: AuthIdentity
    ) -> Response:
        prepared = self._prepare_send(data, identity.id)
        final: dict[str, Any] = {}
        async for _event in self._execute_task(prepared, final):
            pass
        return rest_response(SendMessageResponse(task=final["task"]))

    async def _rest_stream_send(
        self, data: dict[str, Any], identity: AuthIdentity
    ) -> Response | EventStream:
        prepared = self._prepare_send(data, identity.id)
        return EventStream(self._rest_stream_frames(self._execute_task(prepared, {})))

    async def _rest_get_task_action(
        self,
        task_reference: str,
        query_string: bytes,
        identity: AuthIdentity,
    ) -> Response | EventStream:
        query = parse_rest_query(query_string)
        task_id, action = _task_action(task_reference)
        if action == "subscribe":
            return await self._rest_subscribe(task_id, identity)
        if action is not None:
            raise A2AError(INVALID_PARAMS, f"Unsupported task action {action!r}")
        return await self._rest_get_task(
            task_id,
            _query_int(query.get("historyLength"), "historyLength"),
            identity,
        )

    async def _rest_get_task(
        self,
        task_id: str,
        history_length: int | None,
        identity: AuthIdentity,
    ) -> Response:
        record = self._store_instance().get(task_id, principal=identity.id)
        if record is None:
            raise A2AError(TASK_NOT_FOUND, f"Task {task_id!r} not found")
        record = await self._reconcile_task(record)
        task = _project_task(record.task, history_length=history_length)
        return rest_response(task)

    async def _rest_list_tasks(
        self, request: ListTasksRequest, identity: AuthIdentity
    ) -> Response:
        return rest_response(await self._list_tasks(request, identity.id))

    async def _rest_list_query(
        self,
        *,
        context_id: str | None,
        status: str | None,
        page_size: str | None,
        page_token: str | None,
        history_length: str | None,
        status_timestamp_after: str | None,
        include_artifacts: str | None,
        tenant: str | None,
        identity: AuthIdentity,
    ) -> Response:
        request = ListTasksRequest(
            tenant=tenant,
            context_id=context_id,
            status=status,
            page_size=_query_int(page_size, "pageSize"),
            page_token=page_token,
            history_length=_query_int(history_length, "historyLength"),
            status_timestamp_after=status_timestamp_after,
            include_artifacts=_query_bool(include_artifacts, "includeArtifacts"),
        )
        return await self._rest_list_tasks(request, identity)

    async def _rest_list_from_query(
        self, query_string: bytes, identity: AuthIdentity
    ) -> Response:
        query = parse_rest_query(query_string)
        return await self._rest_list_query(
            context_id=query.get("contextId"),
            status=query.get("status"),
            page_size=query.get("pageSize"),
            page_token=query.get("pageToken"),
            history_length=query.get("historyLength"),
            status_timestamp_after=query.get("statusTimestampAfter"),
            include_artifacts=query.get("includeArtifacts"),
            tenant=query.get("tenant"),
            identity=identity,
        )

    async def _rest_cancel(self, task_id: str, identity: AuthIdentity) -> Response:
        return rest_response(await self._cancel_task(task_id, identity.id))

    async def _rest_subscribe(
        self, task_id: str, identity: AuthIdentity
    ) -> Response | EventStream:
        record = self._store_instance().get(task_id, principal=identity.id)
        if record is None:
            raise A2AError(TASK_NOT_FOUND, f"Task {task_id!r} not found")
        record = await self._reconcile_task(record)
        if record.task.status.state in TERMINAL_TASK_STATES:
            raise A2AError(UNSUPPORTED_OPERATION, "Task is already terminal")
        return EventStream(self._rest_stream_frames(self._subscribe_events(record)))

    async def _rest_stream_frames(self, events) -> AsyncIterator[bytes]:
        try:
            async for event in events:
                yield sse_frame(wire(event))
        except A2AError as error:
            yield rest_error_frame(error)
        except Exception:
            logger.exception("A2A REST stream failed")
            yield rest_error_frame(A2AError(INTERNAL_ERROR, "Internal error"))

    async def _dispatch_rpc(  # noqa: C901
        self, data: JsonRpcRequest, identity: AuthIdentity
    ) -> Response | EventStream:
        if data.jsonrpc != "2.0":
            raise A2AError(INVALID_REQUEST, "jsonrpc must be '2.0'")
        method = data.method
        params = data.params or {}
        principal = identity.id
        if method == "SendMessage":
            prepared = self._prepare_send(params, principal)
            final: dict[str, Any] = {}
            async for _event in self._execute_task(prepared, final):
                pass
            task = final["task"]
            result = SendMessageResponse(task=task)
            return Response(encode_json(rpc_result(data.id, result)))
        if method == "SendStreamingMessage":
            prepared = self._prepare_send(params, principal)
            return EventStream(self._stream_send_rpc(prepared, data.id))
        if method == "GetTask":
            request = _convert_params(params, GetTaskRequest)
            record = self._store_instance().get(request.id, principal=principal)
            if record is None:
                raise A2AError(TASK_NOT_FOUND, f"Task {request.id!r} not found")
            record = await self._reconcile_task(record)
            task = _project_task(record.task, history_length=request.history_length)
            return Response(encode_json(rpc_result(data.id, task)))
        if method == "ListTasks":
            request = _convert_params(params, ListTasksRequest)
            response = await self._list_tasks(request, principal)
            return Response(encode_json(rpc_result(data.id, response)))
        if method == "CancelTask":
            request = _convert_params(params, CancelTaskRequest)
            task = await self._cancel_task(request.id, principal)
            return Response(encode_json(rpc_result(data.id, task)))
        if method == "SubscribeToTask":
            request = _convert_params(params, SubscribeToTaskRequest)
            record = self._store_instance().get(request.id, principal=principal)
            if record is None:
                raise A2AError(TASK_NOT_FOUND, f"Task {request.id!r} not found")
            return EventStream(self._stream_subscribe_rpc(record, data.id))
        if method in {
            "CreateTaskPushNotificationConfig",
            "GetTaskPushNotificationConfig",
            "ListTaskPushNotificationConfigs",
            "DeleteTaskPushNotificationConfig",
        }:
            raise A2AError(
                PUSH_NOTIFICATION_NOT_SUPPORTED,
                "Push notifications are not supported",
            )
        if method == "GetExtendedAgentCard":
            raise A2AError(
                EXTENDED_AGENT_CARD_NOT_CONFIGURED,
                "Extended agent card is not configured",
            )
        raise A2AError(METHOD_NOT_FOUND, f"Unknown method {method!r}")

    def _validate_replay(self, record: TaskRecord, text: str) -> None:
        if record.request_hash:
            if record.request_hash != request_text_hash(text):
                raise A2AError(
                    INVALID_PARAMS,
                    "`messageId` was already used with different message content",
                )
            return
        if record.task.history:
            first = record.task.history[0]
            if first.role == Role.USER and get_message_text(first) != text:
                raise A2AError(
                    INVALID_PARAMS,
                    "`messageId` was already used with different message content",
                )

    def _prepare_send(  # noqa: C901
        self, params: dict[str, Any], principal: str
    ) -> _PreparedMessage:
        request = _convert_params(params, SendMessageRequest)
        message = request.message
        if not message.parts:
            raise A2AError(INVALID_PARAMS, "Message must contain at least one part")
        for part in message.parts:
            if part.raw is not None or part.url is not None or part.data is not None:
                raise A2AError(
                    CONTENT_TYPE_NOT_SUPPORTED,
                    "Only text/plain parts are supported",
                )
        text = get_message_text(message)
        if not text:
            raise A2AError(INVALID_PARAMS, "Message must contain non-empty text")
        request_id = message.message_id or uuid4().hex
        if message.task_id:
            record = self._store_instance().get(message.task_id, principal=principal)
            if record is None:
                raise A2AError(TASK_NOT_FOUND, f"Task {message.task_id!r} not found")
            if record.task.status.state in TERMINAL_TASK_STATES:
                raise A2AError(INVALID_PARAMS, "Task is already terminal")
            raise A2AError(
                UNSUPPORTED_OPERATION,
                "Continuing an existing task is not supported yet",
            )
        existing = None
        if message.context_id:
            context_id = message.context_id
            thread_id = self._thread_id(context_id)
            if not self._store_instance().claim_context(context_id, principal):
                raise A2AError(INVALID_PARAMS, "Context is not available")
            existing = self._store_instance().get_by_request(
                thread_id, request_id, principal=principal
            )
        else:
            existing = self._store_instance().get_by_request_id(
                request_id, principal=principal
            )
            if existing is not None:
                context_id = existing.task.context_id
                thread_id = existing.thread_id
            else:
                context_id = uuid4().hex
                while not self._store_instance().claim_context(context_id, principal):
                    context_id = uuid4().hex
                thread_id = self._thread_id(context_id)
        task_id = message.task_id or uuid4().hex
        if existing is not None:
            self._validate_replay(existing, text)
            task_id = existing.task.id
        return _PreparedMessage(
            text=text,
            message=message,
            context_id=context_id,
            task_id=task_id,
            request_id=request_id,
            thread_id=thread_id,
            principal=principal,
            existing=existing,
        )

    async def _ensure_thread(self, thread_id: str) -> None:
        try:
            await self.service.open_thread(self.agent_id, thread_id=thread_id)
        except Exception as error:
            raise _service_error(error) from error

    async def _execute_task(
        self,
        prepared: _PreparedMessage,
        final: dict[str, Any],
    ) -> AsyncIterator[StreamResponse]:
        if prepared.existing is not None:
            record = await self._reconcile_task(prepared.existing)
            if record.task.status.state in SETTLED_TASK_STATES:
                final["task"] = record.task
                yield StreamResponse(task=record.task)
                return
            self._ensure_finalizer(record)
            async with self.service.watch(record.thread_id) as watcher:
                watcher.release_snapshot()
                yield StreamResponse(task=record.task)
                async for event in self._follow_run(record, watcher, final):
                    yield event
            return
        await self._ensure_thread(prepared.thread_id)
        async with self.service.watch(prepared.thread_id) as watcher:
            watcher.release_snapshot()
            try:
                receipt = await self.service.prompt(
                    prepared.thread_id,
                    prepared.text,
                    request_id=prepared.request_id,
                    run_id=prepared.task_id,
                )
            except Exception as error:
                raise _service_error(error) from error
            initial_task = Task(
                id=prepared.task_id,
                context_id=prepared.context_id,
                status=TaskStatus(
                    state=TaskState.WORKING, timestamp=utc_now_isoformat()
                ),
                history=[prepared.message],
            )
            record = self._store_instance().save(
                initial_task,
                thread_id=prepared.thread_id,
                run_id=receipt.run_id,
                request_id=prepared.request_id,
                request_text=prepared.text,
                principal=prepared.principal,
            )
            self._ensure_finalizer(record)
            yield StreamResponse(task=initial_task)
            async for event in self._follow_run(record, watcher, final):
                yield event

    async def _follow_run(  # noqa: C901
        self,
        record: TaskRecord,
        watcher,
        final: dict[str, Any],
    ) -> AsyncIterator[StreamResponse]:
        task = record.task
        task_id = task.id
        context_id = task.context_id
        artifact_id = task.artifacts[0].artifact_id if task.artifacts else uuid4().hex
        sent_chunks = 1 if task.artifacts else 0
        accumulated = ""
        last_chunk_sent = False
        finalizer = self._ensure_finalizer(record)
        next_event: asyncio.Task[Any] | None = None
        try:
            while True:
                if next_event is None:
                    next_event = asyncio.create_task(self._next_watcher_event(watcher))
                done, _ = await asyncio.wait(
                    (next_event, finalizer),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if next_event in done:
                    event = next_event.result()
                    next_event = None
                    if event is None:
                        break
                    if event.run_id != record.run_id:
                        continue
                    if event.type == "message.delta":
                        delta = event.data.get("delta")
                        if isinstance(delta, str) and delta:
                            accumulated += delta
                            yield StreamResponse(
                                artifact_update=TaskArtifactUpdateEvent(
                                    task_id=task_id,
                                    context_id=context_id,
                                    artifact=Artifact(
                                        artifact_id=artifact_id,
                                        name="response",
                                        parts=[new_text_part(delta)],
                                    ),
                                    append=sent_chunks > 0,
                                    last_chunk=False,
                                )
                            )
                            sent_chunks += 1
                    elif event.type == "message.end":
                        content = event.data.get("content")
                        if content is not None:
                            if isinstance(content, str):
                                output = content
                            else:
                                output = msgspec.json.encode(content).decode("utf-8")
                            if sent_chunks == 0 and output:
                                yield StreamResponse(
                                    artifact_update=TaskArtifactUpdateEvent(
                                        task_id=task_id,
                                        context_id=context_id,
                                        artifact=Artifact(
                                            artifact_id=artifact_id,
                                            name="response",
                                            parts=[new_text_part(output)],
                                        ),
                                        append=False,
                                        last_chunk=True,
                                    )
                                )
                                sent_chunks = 1
                                last_chunk_sent = True
                            elif sent_chunks > 0 and not last_chunk_sent:
                                yield StreamResponse(
                                    artifact_update=TaskArtifactUpdateEvent(
                                        task_id=task_id,
                                        context_id=context_id,
                                        artifact=Artifact(
                                            artifact_id=artifact_id,
                                            name="response",
                                            parts=[],
                                        ),
                                        append=True,
                                        last_chunk=True,
                                    )
                                )
                                last_chunk_sent = True
                    elif event.type == "tool.start":
                        tool_name = event.data.get("tool_name") or event.data.get(
                            "name"
                        )
                        if tool_name:
                            yield StreamResponse(
                                status_update=TaskStatusUpdateEvent(
                                    task_id=task_id,
                                    context_id=context_id,
                                    status=TaskStatus(
                                        state=TaskState.WORKING,
                                        timestamp=utc_now_isoformat(),
                                    ),
                                    metadata={"tool": tool_name},
                                )
                            )
                    elif event.type in {
                        "run.end",
                        "run.error",
                        "run.paused",
                        "run.interrupted",
                    }:
                        break
                    continue
                if finalizer in done:
                    break
        finally:
            if next_event is not None:
                next_event.cancel()
                await asyncio.gather(next_event, return_exceptions=True)
        try:
            final_task = await asyncio.shield(finalizer)
        except Exception:
            logger.exception("A2A task finalization failed for %s", task_id)
            latest = self._store_instance().get(task_id, principal=record.principal)
            if latest is None:
                raise
            final_task = latest.task
        final["task"] = final_task
        if final_task.status.state == TaskState.COMPLETED and not last_chunk_sent:
            final_output = get_task_text(final_task)
            if final_output:
                if sent_chunks == 0:
                    yield StreamResponse(
                        artifact_update=TaskArtifactUpdateEvent(
                            task_id=task_id,
                            context_id=context_id,
                            artifact=Artifact(
                                artifact_id=artifact_id,
                                name="response",
                                parts=[new_text_part(final_output)],
                            ),
                            append=False,
                            last_chunk=True,
                        )
                    )
                elif final_output.startswith(accumulated) and len(final_output) > len(
                    accumulated
                ):
                    yield StreamResponse(
                        artifact_update=TaskArtifactUpdateEvent(
                            task_id=task_id,
                            context_id=context_id,
                            artifact=Artifact(
                                artifact_id=artifact_id,
                                name="response",
                                parts=[new_text_part(final_output[len(accumulated) :])],
                            ),
                            append=True,
                            last_chunk=True,
                        )
                    )
                else:
                    yield StreamResponse(
                        artifact_update=TaskArtifactUpdateEvent(
                            task_id=task_id,
                            context_id=context_id,
                            artifact=Artifact(
                                artifact_id=artifact_id,
                                name="response",
                                parts=[],
                            ),
                            append=True,
                            last_chunk=True,
                        )
                    )
        yield StreamResponse(
            status_update=TaskStatusUpdateEvent(
                task_id=task_id,
                context_id=context_id,
                status=final_task.status,
            )
        )

    async def _stream_send_rpc(
        self,
        prepared: _PreparedMessage,
        request_id: str | int | None,
    ) -> AsyncIterator[bytes]:
        final: dict[str, Any] = {}
        try:
            async for event in self._execute_task(prepared, final):
                yield sse_frame(rpc_result(request_id, event))
        except A2AError as error:
            yield sse_frame(rpc_error(request_id, error), event="error")
        except Exception:
            logger.exception("A2A streaming execution failed")
            yield sse_frame(
                rpc_error(request_id, A2AError(INTERNAL_ERROR, "Internal error")),
                event="error",
            )

    async def _subscribe_events(
        self, record: TaskRecord
    ) -> AsyncIterator[StreamResponse]:
        record = await self._reconcile_task(record)
        if record.task.status.state in SETTLED_TASK_STATES:
            yield StreamResponse(task=record.task)
            return
        self._ensure_finalizer(record)
        final: dict[str, Any] = {}
        async with self.service.watch(record.thread_id) as watcher:
            watcher.release_snapshot()
            yield StreamResponse(task=record.task)
            async for event in self._follow_run(record, watcher, final):
                yield event

    async def _stream_subscribe_rpc(
        self,
        record: TaskRecord,
        request_id: str | int | None,
    ) -> AsyncIterator[bytes]:
        try:
            async for event in self._subscribe_events(record):
                yield sse_frame(rpc_result(request_id, event))
        except A2AError as error:
            yield sse_frame(rpc_error(request_id, error), event="error")
        except Exception:
            logger.exception("A2A subscribe stream failed")
            yield sse_frame(
                rpc_error(request_id, A2AError(INTERNAL_ERROR, "Internal error")),
                event="error",
            )

    async def _cancel_task(self, task_id: str, principal: str) -> Task:
        record = self._store_instance().get(task_id, principal=principal)
        if record is None:
            raise A2AError(TASK_NOT_FOUND, f"Task {task_id!r} not found")
        record = await self._reconcile_task(record)
        if record.task.status.state in TERMINAL_TASK_STATES:
            raise A2AError(TASK_NOT_CANCELABLE, "Task cannot be canceled")
        try:
            interrupted = await self.service.interrupt(record.thread_id, record.run_id)
        except Exception as error:
            raise _service_error(error) from error
        if not interrupted:
            raise A2AError(TASK_NOT_CANCELABLE, "Task cannot be canceled")
        finalizer = self._ensure_finalizer(record)
        try:
            canceled = await asyncio.shield(finalizer)
        except Exception:
            logger.debug("A2A cancel finalization fallback", exc_info=True)
            receipt = await self._read_receipt(record)
            status = receipt.status if receipt is not None else "interrupted"
            if status not in {"interrupted", "failed", "completed", "paused"}:
                status = "interrupted"
            canceled = self._build_final_task(
                record,
                status=status,
                output=None,
                error=receipt.error if receipt is not None else None,
            )
            self._store_instance().save(
                canceled,
                thread_id=record.thread_id,
                run_id=record.run_id,
                request_id=record.request_id,
                principal=record.principal,
            )
        if canceled.status.state not in TERMINAL_TASK_STATES:
            status_message = new_text_message(
                "Task canceled",
                role=Role.AGENT,
                context_id=record.task.context_id,
                task_id=task_id,
            )
            canceled = Task(
                id=task_id,
                context_id=record.task.context_id,
                status=TaskStatus(
                    state=TaskState.CANCELED,
                    message=status_message,
                    timestamp=utc_now_isoformat(),
                ),
                artifacts=record.task.artifacts,
                history=[*record.task.history, status_message],
                metadata=record.task.metadata,
            )
            self._store_instance().save(
                canceled,
                thread_id=record.thread_id,
                run_id=record.run_id,
                request_id=record.request_id,
                principal=record.principal,
            )
        return canceled

    async def _list_tasks(  # noqa: C901
        self, request: ListTasksRequest, principal: str
    ) -> ListTasksResponse:
        records = []
        for record in self._store_instance().list_records(principal=principal):
            if record.task.status.state in SETTLED_TASK_STATES:
                records.append(record)
            else:
                records.append(await self._reconcile_task(record))
        threshold = None
        if request.status_timestamp_after:
            threshold = parse_utc_timestamp(request.status_timestamp_after)
            if threshold is None:
                raise A2AError(
                    INVALID_PARAMS,
                    "`status_timestamp_after` must be an RFC 3339 timestamp",
                )
        filtered = []
        for record in records:
            task = record.task
            if request.context_id and task.context_id != request.context_id:
                continue
            if request.status and task.status.state != request.status:
                continue
            if threshold is not None and record.updated_at <= threshold:
                continue
            filtered.append(record)
        page_size = request.page_size or 50
        if page_size <= 0 or page_size > 100:
            raise A2AError(INVALID_PARAMS, "`page_size` must be between 1 and 100")
        offset = 0
        if request.page_token:
            try:
                offset = int(request.page_token)
            except ValueError as error:
                raise A2AError(INVALID_PARAMS, "Invalid `page_token`") from error
            if offset < 0:
                raise A2AError(INVALID_PARAMS, "Invalid `page_token`")
        page_records = filtered[offset : offset + page_size]
        include_artifacts = bool(request.include_artifacts)
        tasks = [
            _project_task(
                record.task,
                history_length=request.history_length,
                include_artifacts=include_artifacts,
            )
            for record in page_records
        ]
        next_offset = offset + len(page_records)
        next_token = str(next_offset) if next_offset < len(filtered) else ""
        return ListTasksResponse(
            tasks=tasks,
            next_page_token=next_token,
            page_size=page_size,
            total_size=len(filtered),
        )


__all__ = ["A2AExtension"]
