"""HTTP+JSON/REST binding helpers for A2A."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import Any

import msgspec
from msgflux.runtime.service.http import EventStream, Response, parse_query_pairs
from msgflux.runtime.service.http.asgi import _MAX_BODY_BYTES

from msgflux_a2a.protocols.a2a.codec import encode_json, sse_frame
from msgflux_a2a.protocols.a2a.errors import (
    CONTENT_TYPE_NOT_SUPPORTED,
    EXTENDED_AGENT_CARD_NOT_CONFIGURED,
    EXTENSION_SUPPORT_REQUIRED,
    INTERNAL_ERROR,
    INVALID_AGENT_RESPONSE,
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
from msgflux_a2a.protocols.a2a.types import A2A_JSON_MEDIA_TYPE, wire

logger = logging.getLogger(__name__)

REST_HEADERS = ((b"content-type", A2A_JSON_MEDIA_TYPE.encode("utf-8")),)

# A2A error code -> (HTTP status, google.rpc.Status code, ErrorInfo reason).
_ERROR_MAP: dict[int, tuple[int, str, str]] = {
    TASK_NOT_FOUND: (404, "NOT_FOUND", "TASK_NOT_FOUND"),
    TASK_NOT_CANCELABLE: (400, "FAILED_PRECONDITION", "TASK_NOT_CANCELABLE"),
    PUSH_NOTIFICATION_NOT_SUPPORTED: (
        400,
        "FAILED_PRECONDITION",
        "PUSH_NOTIFICATION_NOT_SUPPORTED",
    ),
    UNSUPPORTED_OPERATION: (400, "FAILED_PRECONDITION", "UNSUPPORTED_OPERATION"),
    CONTENT_TYPE_NOT_SUPPORTED: (400, "INVALID_ARGUMENT", "CONTENT_TYPE_NOT_SUPPORTED"),
    INVALID_AGENT_RESPONSE: (500, "INTERNAL", "INVALID_AGENT_RESPONSE"),
    EXTENDED_AGENT_CARD_NOT_CONFIGURED: (
        400,
        "FAILED_PRECONDITION",
        "EXTENDED_AGENT_CARD_NOT_CONFIGURED",
    ),
    EXTENSION_SUPPORT_REQUIRED: (
        400,
        "FAILED_PRECONDITION",
        "EXTENSION_SUPPORT_REQUIRED",
    ),
    VERSION_NOT_SUPPORTED: (400, "FAILED_PRECONDITION", "VERSION_NOT_SUPPORTED"),
    INVALID_PARAMS: (400, "INVALID_ARGUMENT", "INVALID_PARAMS"),
    INVALID_REQUEST: (400, "INVALID_ARGUMENT", "INVALID_REQUEST"),
    METHOD_NOT_FOUND: (404, "NOT_FOUND", "METHOD_NOT_FOUND"),
    INTERNAL_ERROR: (500, "INTERNAL", "INTERNAL"),
}


def rest_response(value: Any, *, status_code: int = 200) -> Response:
    """Encode an A2A JSON object for the HTTP+JSON binding."""
    return Response(
        encode_json(wire(value)),
        status_code=status_code,
        headers=REST_HEADERS,
    )


def rest_error_payload(error: A2AError) -> dict[str, Any]:
    status_code, grpc_status, reason = _ERROR_MAP.get(
        error.code,
        (500, "INTERNAL", "INTERNAL"),
    )
    return {
        "error": {
            "code": status_code,
            "status": grpc_status,
            "message": error.message,
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "reason": reason,
                    "domain": "a2a-protocol.org",
                }
            ],
        }
    }


def rest_error_response(error: A2AError) -> Response:
    payload = rest_error_payload(error)
    return Response(
        encode_json(payload),
        status_code=payload["error"]["code"],
        headers=REST_HEADERS,
    )


def rest_error_frame(error: A2AError) -> bytes:
    return sse_frame(rest_error_payload(error), event="error")


class RestRequest:
    """Read a REST JSON body after the host's ASGI routing stage.

    The AgentService router decodes typed bodies before invoking handlers and
    returns its native 422 envelope on failure. Returning this response object
    lets the A2A REST binding parse the body itself, keeping the host body-size
    limit while returning errors in the A2A ``google.rpc.Status`` envelope.
    """

    def __init__(
        self,
        callback: Callable[[Any], Awaitable[Response | EventStream]],
        *,
        headers: dict[bytes, bytes],
    ) -> None:
        self.callback = callback
        self.headers = headers

    async def _read_body(self, receive) -> bytes | None:
        length = self.headers.get(b"content-length", b"0")
        if not length.isdigit():
            raise A2AError(INVALID_REQUEST, "Invalid Content-Length")
        if int(length) > _MAX_BODY_BYTES:
            raise A2AError(INVALID_REQUEST, "Request body is too large")
        chunks: bytearray | None = None
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return None
            chunk = message.get("body", b"")
            if (len(chunks) if chunks is not None else 0) + len(
                chunk
            ) > _MAX_BODY_BYTES:
                raise A2AError(INVALID_REQUEST, "Request body is too large")
            if chunks is None:
                if not message.get("more_body"):
                    return bytes(chunk)
                chunks = bytearray(chunk)
            else:
                chunks.extend(chunk)
            if not message.get("more_body"):
                return bytes(chunks)

    async def send(self, receive, send) -> None:
        try:
            raw = await self._read_body(receive)
        except A2AError as error:
            await rest_error_response(error).send(receive, send)
            return
        if raw is None:
            return
        try:
            data = msgspec.json.decode(raw)
        except (msgspec.DecodeError, TypeError, ValueError):
            await rest_error_response(
                A2AError(INVALID_REQUEST, "Invalid JSON payload")
            ).send(receive, send)
            return
        try:
            response = await self.callback(data)
        except A2AError as error:
            response = rest_error_response(error)
        except Exception:
            logger.exception("A2A REST request body dispatch failed")
            response = rest_error_response(A2AError(INTERNAL_ERROR, "Internal error"))
        await response.send(receive, send)


def parse_rest_query(query_string: bytes) -> dict[str, str]:
    try:
        pairs = parse_query_pairs(query_string)
    except (TypeError, ValueError) as error:
        raise A2AError(INVALID_REQUEST, "Invalid query string") from error
    query: dict[str, str] = {}
    for name, value in pairs:
        if name in query:
            raise A2AError(INVALID_PARAMS, f"Duplicate query parameter {name!r}")
        query[name] = value
    return query


__all__ = [
    "REST_HEADERS",
    "RestRequest",
    "parse_rest_query",
    "rest_error_frame",
    "rest_error_payload",
    "rest_error_response",
    "rest_response",
]
