"""HTTP+JSON/REST binding helpers for A2A."""

from __future__ import annotations

from typing import Any

from msgflux.runtime.service.http import Response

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


__all__ = [
    "REST_HEADERS",
    "rest_error_frame",
    "rest_error_payload",
    "rest_error_response",
    "rest_response",
]
