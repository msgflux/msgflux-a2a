"""Plain callable tool for delegating to a remote A2A agent."""

from __future__ import annotations

import asyncio

from msgflux_a2a.protocols.a2a.client import A2AClient
from msgflux_a2a.protocols.a2a.errors import INVALID_AGENT_RESPONSE, A2AError
from msgflux_a2a.protocols.a2a.types import (
    Message,
    Task,
    TaskState,
    get_message_text,
    get_task_text,
)


class A2AAgent:
    """Query a remote A2A agent and return its text response.

    Use an instance in an Agent's ``tools`` list.
    """

    name = "a2a_agent"
    display_name = "A2A Agent"
    annotations = {"message": str, "return": str}

    def __init__(
        self,
        base_url: str,
        *,
        name: str | None = None,
        token: str | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 60.0,
        context_id: str | None = None,
        client: A2AClient | None = None,
        allow_cross_origin: bool = False,
    ) -> None:
        if name is not None:
            if not isinstance(name, str) or not name.strip():
                raise ValueError("`name` must be a non-empty string")
            self.name = name
        self.base_url = base_url
        self.token = token
        self.headers = dict(headers or {})
        self.timeout = timeout
        self.context_id = context_id
        self.allow_cross_origin = allow_cross_origin
        self._client = client

    async def _run(self, message: str) -> str:
        if not isinstance(message, str) or not message.strip():
            raise ValueError("`message` must be a non-empty string")
        owned = self._client is None
        client = self._client
        if client is None:
            client = await A2AClient.discover(
                self.base_url,
                token=self.token,
                headers=self.headers,
                timeout=self.timeout,
                allow_cross_origin=self.allow_cross_origin,
            )
        try:
            result = await client.send_message(
                message,
                context_id=self.context_id,
            )
            if isinstance(result, Task):
                if self.context_id is None:
                    self.context_id = result.context_id
                if result.status.state == TaskState.FAILED:
                    text = get_task_text(result) or "A2A task failed"
                    raise A2AError(INVALID_AGENT_RESPONSE, text)
                if result.status.state == TaskState.INPUT_REQUIRED:
                    return get_task_text(result) or "Input required"
                return get_task_text(result)
            if isinstance(result, Message):
                if self.context_id is None and result.context_id:
                    self.context_id = result.context_id
                return get_message_text(result)
            raise A2AError(INVALID_AGENT_RESPONSE, "Unsupported A2A response")
        finally:
            if owned:
                await client.close()

    async def acall(self, message: str) -> str:
        return await self._run(message)

    def __call__(self, message: str) -> str:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(self._run(message))
        raise RuntimeError("A2AAgent is async; use `await acall(...)` here")


__all__ = ["A2AAgent"]
