"""Asynchronous A2A 1.0 JSON-RPC client built on httpx2."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from contextlib import aclosing
from typing import Any
from urllib.parse import urlsplit

import httpx2
import msgspec

from msgflux_a2a.protocols.a2a.codec import (
    parse_rpc_response,
    rpc_request,
)
from msgflux_a2a.protocols.a2a.errors import (
    INVALID_PARAMS,
    A2AClientError,
    A2AError,
)
from msgflux_a2a.protocols.a2a.types import (
    A2A_VERSION,
    AGENT_CARD_WELL_KNOWN_PATH,
    AgentCard,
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
    new_text_message,
)

_DEFAULT_TIMEOUT = 30.0
_DEFAULT_MAX_EVENT_SIZE = 16 * 1024 * 1024
_STREAM_TIMEOUT = httpx2.Timeout(connect=10.0, read=None, write=10.0, pool=10.0)


def _headers(
    *,
    token: str | None,
    headers: Mapping[str, str] | None,
    accept: str = "application/json",
) -> dict[str, str]:
    result = dict(headers or {})
    result.setdefault("Accept", accept)
    result.setdefault("A2A-Version", A2A_VERSION)
    if token:
        result.setdefault("Authorization", f"Bearer {token}")
    return result


def _new_http_client(timeout: float) -> httpx2.AsyncClient:
    return httpx2.AsyncClient(
        timeout=timeout,
        trust_env=False,
        follow_redirects=False,
    )


def _validate_max_event_size(value: int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError("`max_event_size` must be a positive integer or None")
    return value


def _rpc_url_from_card(card: AgentCard, base_url: str) -> str:
    for interface in card.supported_interfaces:
        if interface.protocol_binding == "JSONRPC" and interface.url:
            return interface.url.rstrip("/")
    return base_url.rstrip("/")


def _origin(url: str) -> tuple[str, str, int] | None:
    try:
        parsed = urlsplit(url)
        scheme = parsed.scheme.lower()
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        return None
    if scheme not in {"http", "https"} or not hostname:
        return None
    if port is None:
        port = 443 if scheme == "https" else 80
    return scheme, hostname.lower(), port


def _validate_rpc_url(
    base_url: str,
    rpc_url: str,
    *,
    has_credentials: bool,
    allow_cross_origin: bool,
) -> None:
    base_origin = _origin(base_url)
    if base_origin is None:
        raise A2AClientError("A2A base URL must be an absolute HTTP(S) URL")
    rpc_origin = _origin(rpc_url)
    if rpc_origin is None:
        raise A2AClientError(
            "A2A Agent Card advertised an invalid JSON-RPC interface URL"
        )
    if allow_cross_origin or rpc_origin == base_origin:
        return
    if base_origin[0] == "https" and rpc_origin[0] == "http":
        raise A2AClientError(
            "A2A Agent Card downgraded the JSON-RPC interface from HTTPS to HTTP; "
            "pass allow_cross_origin=True only for a trusted Agent Card"
        )
    if has_credentials:
        raise A2AClientError(
            "A2A Agent Card advertised a JSON-RPC interface on a different origin; "
            "refusing to reuse credentials. Pass allow_cross_origin=True only for "
            "a trusted Agent Card"
        )


async def _fetch_card(
    client: httpx2.AsyncClient,
    base_url: str,
    *,
    token: str | None,
    headers: Mapping[str, str] | None,
) -> AgentCard:
    url = base_url.rstrip("/") + AGENT_CARD_WELL_KNOWN_PATH
    try:
        response = await client.get(
            url,
            headers=_headers(token=token, headers=headers),
        )
    except httpx2.HTTPError as error:
        raise A2AClientError(f"Failed to fetch A2A agent card: {error}") from error
    if not response.is_success:
        await response.aread()
        raise A2AClientError(
            f"Failed to fetch A2A agent card: HTTP {response.status_code} "
            f"{response.text}"
        )
    try:
        return msgspec.json.decode(response.content, type=AgentCard)
    except (msgspec.DecodeError, msgspec.ValidationError, TypeError) as error:
        raise A2AClientError("Invalid A2A agent card response") from error


class A2AClient:
    """Client for one A2A 1.0 JSON-RPC endpoint."""

    def __init__(
        self,
        base_url: str,
        *,
        token: str | None = None,
        headers: Mapping[str, str] | None = None,
        rpc_url: str | None = None,
        timeout: float = _DEFAULT_TIMEOUT,
        max_event_size: int | None = _DEFAULT_MAX_EVENT_SIZE,
        client: httpx2.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.rpc_url = (rpc_url or self.base_url).rstrip("/")
        self.token = token
        self.headers = dict(headers or {})
        self.timeout = timeout
        self.max_event_size = _validate_max_event_size(max_event_size)
        self._client = client
        self._owns_client = client is None
        self._card: AgentCard | None = None

    @classmethod
    async def discover(
        cls,
        base_url: str,
        *,
        token: str | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = _DEFAULT_TIMEOUT,
        max_event_size: int | None = _DEFAULT_MAX_EVENT_SIZE,
        client: httpx2.AsyncClient | None = None,
        allow_cross_origin: bool = False,
    ) -> A2AClient:
        """Fetch the Agent Card and construct a client for its JSON-RPC interface.

        Credentials and custom headers are only reused when the advertised
        JSON-RPC interface has the same origin as ``base_url``. Pass
        ``allow_cross_origin=True`` only for a trusted Agent Card that
        intentionally delegates to another origin.
        """
        if not isinstance(allow_cross_origin, bool):
            raise TypeError("`allow_cross_origin` must be a boolean")
        max_event_size = _validate_max_event_size(max_event_size)
        owned = client is None
        http = client if client is not None else _new_http_client(timeout)
        try:
            card = await _fetch_card(
                http,
                base_url,
                token=token,
                headers=headers,
            )
        finally:
            if owned:
                await http.aclose()
        rpc_url = _rpc_url_from_card(card, base_url)
        _validate_rpc_url(
            base_url,
            rpc_url,
            has_credentials=bool(token or headers),
            allow_cross_origin=allow_cross_origin,
        )
        client_instance = cls(
            base_url,
            token=token,
            headers=headers,
            rpc_url=rpc_url,
            timeout=timeout,
            max_event_size=max_event_size,
            client=client,
        )
        client_instance._card = card
        return client_instance

    def _http(self) -> httpx2.AsyncClient:
        if self._client is None:
            self._client = _new_http_client(self.timeout)
            self._owns_client = True
        return self._client

    async def close(self) -> None:
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None
            self._owns_client = False

    async def __aenter__(self) -> A2AClient:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    async def get_agent_card(self, *, use_cache: bool = True) -> AgentCard:
        if use_cache and self._card is not None:
            return self._card
        card = await _fetch_card(
            self._http(),
            self.base_url,
            token=self.token,
            headers=self.headers,
        )
        self._card = card
        return card

    async def _raise_for_status(self, response: httpx2.Response) -> None:
        if response.is_success:
            return
        await response.aread()
        raise A2AClientError(
            f"A2A request failed: HTTP {response.status_code} {response.text}"
        )

    async def _rpc(
        self,
        method: str,
        params: Any = None,
        *,
        request_id: str | int | None = None,
    ) -> Any:
        payload = rpc_request(method, params, request_id=request_id)
        try:
            response = await self._http().post(
                self.rpc_url,
                json=payload,
                headers=_headers(token=self.token, headers=self.headers),
            )
        except httpx2.HTTPError as error:
            raise A2AClientError(f"A2A request failed: {error}") from error
        await self._raise_for_status(response)
        try:
            body = msgspec.json.decode(response.content)
        except (msgspec.DecodeError, TypeError, ValueError) as error:
            raise A2AClientError("Invalid JSON-RPC response from A2A agent") from error
        return parse_rpc_response(body)

    async def _rpc_stream(
        self,
        method: str,
        params: Any = None,
        *,
        request_id: str | int | None = None,
    ) -> AsyncIterator[StreamResponse]:
        payload = rpc_request(method, params, request_id=request_id)
        try:
            async with self._http().sse(
                self.rpc_url,
                method="POST",
                json=payload,
                headers=_headers(
                    token=self.token,
                    headers=self.headers,
                    accept="text/event-stream",
                ),
                timeout=_STREAM_TIMEOUT,
                max_event_size=self.max_event_size,
            ) as source:
                await self._raise_for_status(source.response)
                async for sse in source:
                    try:
                        body = msgspec.json.decode(sse.data)
                    except (msgspec.DecodeError, TypeError, ValueError) as error:
                        raise A2AClientError(
                            "Invalid JSON-RPC event in A2A stream"
                        ) from error
                    result = parse_rpc_response(body)
                    try:
                        yield msgspec.convert(
                            result,
                            type=StreamResponse,
                            strict=False,
                        )
                    except (msgspec.ValidationError, TypeError, ValueError) as error:
                        raise A2AClientError("Invalid A2A stream response") from error
        except (httpx2.HTTPError, httpx2.SSEError, httpx2.DecodingError) as error:
            raise A2AClientError(f"A2A stream failed: {error}") from error

    @staticmethod
    def _message(
        message: Message | str,
        *,
        context_id: str | None,
        task_id: str | None,
        message_id: str | None,
    ) -> Message:
        if isinstance(message, str):
            return new_text_message(
                message,
                role=Role.USER,
                context_id=context_id,
                task_id=task_id,
                message_id=message_id,
            )
        if not isinstance(message, Message):
            raise TypeError("`message` must be a str or Message")
        return Message(
            message_id=message_id or message.message_id,
            role=message.role,
            parts=message.parts,
            context_id=context_id or message.context_id,
            task_id=task_id or message.task_id,
            metadata=message.metadata,
            extensions=message.extensions,
            reference_task_ids=message.reference_task_ids,
        )

    async def send_message(
        self,
        message: Message | str,
        *,
        context_id: str | None = None,
        task_id: str | None = None,
        message_id: str | None = None,
        configuration: Any = None,
        request_id: str | int | None = None,
    ) -> Task | Message:
        prepared = self._message(
            message,
            context_id=context_id,
            task_id=task_id,
            message_id=message_id,
        )
        request = SendMessageRequest(message=prepared, configuration=configuration)
        result = await self._rpc("SendMessage", request, request_id=request_id)
        try:
            response = msgspec.convert(result, type=SendMessageResponse, strict=False)
        except (msgspec.ValidationError, TypeError, ValueError) as error:
            raise A2AClientError("Invalid SendMessage response") from error
        if response.task is not None:
            return response.task
        if response.message is not None:
            return response.message
        raise A2AClientError("SendMessage response contains neither task nor message")

    async def stream_message(
        self,
        message: Message | str,
        *,
        context_id: str | None = None,
        task_id: str | None = None,
        message_id: str | None = None,
        configuration: Any = None,
        request_id: str | int | None = None,
    ) -> AsyncIterator[StreamResponse]:
        prepared = self._message(
            message,
            context_id=context_id,
            task_id=task_id,
            message_id=message_id,
        )
        request = SendMessageRequest(message=prepared, configuration=configuration)
        stream = self._rpc_stream(
            "SendStreamingMessage", request, request_id=request_id
        )
        async with aclosing(stream):
            async for event in stream:
                yield event

    async def get_task(
        self,
        task_id: str,
        *,
        history_length: int | None = None,
        tenant: str | None = None,
    ) -> Task:
        if not isinstance(task_id, str) or not task_id:
            raise A2AError(INVALID_PARAMS, "`task_id` must be a non-empty string")
        request = GetTaskRequest(
            id=task_id,
            history_length=history_length,
            tenant=tenant,
        )
        result = await self._rpc("GetTask", request)
        try:
            return msgspec.convert(result, type=Task, strict=False)
        except (msgspec.ValidationError, TypeError, ValueError) as error:
            raise A2AClientError("Invalid GetTask response") from error

    async def list_tasks(
        self,
        *,
        context_id: str | None = None,
        status: str | None = None,
        page_size: int | None = None,
        page_token: str | None = None,
        history_length: int | None = None,
        status_timestamp_after: str | None = None,
        include_artifacts: bool | None = None,
        tenant: str | None = None,
    ) -> ListTasksResponse:
        request = ListTasksRequest(
            tenant=tenant,
            context_id=context_id,
            status=status,
            page_size=page_size,
            page_token=page_token,
            history_length=history_length,
            status_timestamp_after=status_timestamp_after,
            include_artifacts=include_artifacts,
        )
        result = await self._rpc("ListTasks", request)
        try:
            return msgspec.convert(result, type=ListTasksResponse, strict=False)
        except (msgspec.ValidationError, TypeError, ValueError) as error:
            raise A2AClientError("Invalid ListTasks response") from error

    async def cancel_task(
        self,
        task_id: str,
        *,
        metadata: dict[str, Any] | None = None,
        tenant: str | None = None,
    ) -> Task:
        request = CancelTaskRequest(id=task_id, metadata=metadata, tenant=tenant)
        result = await self._rpc("CancelTask", request)
        try:
            return msgspec.convert(result, type=Task, strict=False)
        except (msgspec.ValidationError, TypeError, ValueError) as error:
            raise A2AClientError("Invalid CancelTask response") from error

    async def subscribe(self, task_id: str, *, tenant: str | None = None):
        request = SubscribeToTaskRequest(id=task_id, tenant=tenant)
        stream = self._rpc_stream("SubscribeToTask", request)
        async with aclosing(stream):
            async for event in stream:
                yield event


__all__ = ["A2AClient"]
