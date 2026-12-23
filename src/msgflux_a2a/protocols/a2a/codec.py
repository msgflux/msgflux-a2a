"""JSON-RPC 2.0 and SSE helpers for the A2A wire format."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import msgspec

from msgflux_a2a.protocols.a2a.errors import (
    INTERNAL_ERROR,
    INVALID_REQUEST,
    A2AError,
)


class JsonRpcRequest(msgspec.Struct, rename="camel", omit_defaults=True):
    jsonrpc: str = "2.0"
    id: str | int | None = None
    method: str = ""
    params: dict[str, Any] | None = None


def encode_json(value: Any) -> bytes:
    return msgspec.json.encode(value)


def decode_json(data: bytes | str, type_: Any = Any) -> Any:
    return msgspec.json.decode(data, type=type_)


def rpc_request(
    method: str,
    params: Any = None,
    *,
    request_id: str | int | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "jsonrpc": "2.0",
        "id": request_id if request_id is not None else uuid4().hex,
        "method": method,
    }
    if params is not None:
        payload["params"] = msgspec.json.decode(msgspec.json.encode(params))
    return payload


def rpc_result(request_id: str | int | None, result: Any) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "result": msgspec.json.decode(msgspec.json.encode(result)),
    }


def rpc_error(
    request_id: str | int | None,
    error: A2AError | Exception,
) -> dict[str, Any]:
    if isinstance(error, A2AError):
        code = error.code
        message = error.message
        data = error.data
    else:
        code = INTERNAL_ERROR
        message = "Internal error"
        data = None
    body: dict[str, Any] = {
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {"code": code, "message": message},
    }
    if data is not None:
        body["error"]["data"] = msgspec.json.decode(msgspec.json.encode(data))
    return body


def parse_rpc_response(payload: dict[str, Any]) -> Any:
    if not isinstance(payload, dict):
        raise A2AError(INVALID_REQUEST, "JSON-RPC response must be an object")
    error = payload.get("error")
    if error is not None:
        if not isinstance(error, dict):
            raise A2AError(INTERNAL_ERROR, "Malformed JSON-RPC error")
        raise A2AError(
            int(error.get("code", INTERNAL_ERROR)),
            error.get("message"),
            data=error.get("data"),
        )
    if "result" not in payload:
        raise A2AError(INTERNAL_ERROR, "JSON-RPC response has no result")
    return payload["result"]


def sse_frame(payload: dict[str, Any], *, event: str | None = None) -> bytes:
    data = msgspec.json.encode(payload)
    prefix = b""
    if event:
        prefix = b"event: " + event.encode("utf-8") + b"\r\n"
    return prefix + b"data: " + data + b"\r\n\r\n"


__all__ = [
    "JsonRpcRequest",
    "decode_json",
    "encode_json",
    "parse_rpc_response",
    "rpc_error",
    "rpc_request",
    "rpc_result",
    "sse_frame",
]
