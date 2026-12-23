"""A2A 1.0 wire types and text helpers."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import msgspec

AGENT_CARD_WELL_KNOWN_PATH = "/.well-known/agent-card.json"
A2A_VERSION = "1.0"
A2A_JSON_MEDIA_TYPE = "application/a2a+json"


class Role:
    UNSPECIFIED = "ROLE_UNSPECIFIED"
    USER = "ROLE_USER"
    AGENT = "ROLE_AGENT"


class TaskState:
    UNSPECIFIED = "TASK_STATE_UNSPECIFIED"
    SUBMITTED = "TASK_STATE_SUBMITTED"
    WORKING = "TASK_STATE_WORKING"
    COMPLETED = "TASK_STATE_COMPLETED"
    FAILED = "TASK_STATE_FAILED"
    CANCELED = "TASK_STATE_CANCELED"
    INPUT_REQUIRED = "TASK_STATE_INPUT_REQUIRED"
    REJECTED = "TASK_STATE_REJECTED"
    AUTH_REQUIRED = "TASK_STATE_AUTH_REQUIRED"


TERMINAL_TASK_STATES = frozenset(
    {
        TaskState.COMPLETED,
        TaskState.FAILED,
        TaskState.CANCELED,
        TaskState.REJECTED,
    }
)
INTERRUPTED_TASK_STATES = frozenset({TaskState.INPUT_REQUIRED, TaskState.AUTH_REQUIRED})


class Part(msgspec.Struct, rename="camel", omit_defaults=True):
    """One A2A content part; exactly one of text/raw/url/data is set."""

    text: str | None = None
    raw: bytes | None = None
    url: str | None = None
    data: Any = None
    metadata: dict[str, Any] | None = None
    filename: str | None = None
    media_type: str | None = None


class Message(msgspec.Struct, rename="camel", omit_defaults=True):
    message_id: str
    role: str
    parts: list[Part] = msgspec.field(default_factory=list)
    context_id: str | None = None
    task_id: str | None = None
    metadata: dict[str, Any] | None = None
    extensions: list[str] | None = None
    reference_task_ids: list[str] | None = None


class Artifact(msgspec.Struct, rename="camel", omit_defaults=True):
    artifact_id: str
    parts: list[Part] = msgspec.field(default_factory=list)
    name: str | None = None
    description: str | None = None
    metadata: dict[str, Any] | None = None
    extensions: list[str] | None = None


class TaskStatus(msgspec.Struct, rename="camel", omit_defaults=True):
    state: str
    message: Message | None = None
    timestamp: str | None = None


class Task(msgspec.Struct, rename="camel", omit_defaults=True):
    id: str
    context_id: str
    status: TaskStatus
    artifacts: list[Artifact] = msgspec.field(default_factory=list)
    history: list[Message] = msgspec.field(default_factory=list)
    metadata: dict[str, Any] | None = None


class TaskStatusUpdateEvent(msgspec.Struct, rename="camel", omit_defaults=True):
    task_id: str
    context_id: str
    status: TaskStatus
    metadata: dict[str, Any] | None = None


class TaskArtifactUpdateEvent(msgspec.Struct, rename="camel", omit_defaults=True):
    task_id: str
    context_id: str
    artifact: Artifact
    append: bool | None = None
    last_chunk: bool | None = None
    metadata: dict[str, Any] | None = None


class StreamResponse(msgspec.Struct, rename="camel", omit_defaults=True):
    task: Task | None = None
    message: Message | None = None
    status_update: TaskStatusUpdateEvent | None = None
    artifact_update: TaskArtifactUpdateEvent | None = None


class TaskPushNotificationConfig(msgspec.Struct, rename="camel", omit_defaults=True):
    tenant: str | None = None
    id: str | None = None
    task_id: str | None = None
    url: str | None = None
    token: str | None = None
    authentication: dict[str, Any] | None = None


class SendMessageConfiguration(msgspec.Struct, rename="camel", omit_defaults=True):
    accepted_output_modes: list[str] = msgspec.field(default_factory=list)
    task_push_notification_config: TaskPushNotificationConfig | None = None
    history_length: int | None = None
    return_immediately: bool = False


class SendMessageRequest(msgspec.Struct, rename="camel", omit_defaults=True):
    message: Message
    configuration: SendMessageConfiguration | None = None
    metadata: dict[str, Any] | None = None
    tenant: str | None = None


class SendMessageResponse(msgspec.Struct, rename="camel", omit_defaults=True):
    task: Task | None = None
    message: Message | None = None


class GetTaskRequest(msgspec.Struct, rename="camel", omit_defaults=True):
    id: str
    history_length: int | None = None
    tenant: str | None = None


class ListTasksRequest(msgspec.Struct, rename="camel", omit_defaults=True):
    tenant: str | None = None
    context_id: str | None = None
    status: str | None = None
    page_size: int | None = None
    page_token: str | None = None
    history_length: int | None = None
    status_timestamp_after: str | None = None
    include_artifacts: bool | None = None


class ListTasksResponse(msgspec.Struct, rename="camel"):
    tasks: list[Task] = msgspec.field(default_factory=list)
    next_page_token: str = ""
    page_size: int = 0
    total_size: int = 0


class CancelTaskRequest(msgspec.Struct, rename="camel", omit_defaults=True):
    id: str
    metadata: dict[str, Any] | None = None
    tenant: str | None = None


class SubscribeToTaskRequest(msgspec.Struct, rename="camel", omit_defaults=True):
    id: str
    tenant: str | None = None


class AgentCapabilities(msgspec.Struct, rename="camel", omit_defaults=True):
    streaming: bool = False
    push_notifications: bool = False
    extensions: list[dict[str, Any]] | None = None
    extended_agent_card: bool = False


class AgentSkill(msgspec.Struct, rename="camel", omit_defaults=True):
    id: str
    name: str
    description: str = ""
    tags: list[str] = msgspec.field(default_factory=list)
    examples: list[str] = msgspec.field(default_factory=list)
    input_modes: list[str] = msgspec.field(default_factory=list)
    output_modes: list[str] = msgspec.field(default_factory=list)
    security_requirements: list[Any] | None = None


class AgentInterface(msgspec.Struct, rename="camel", omit_defaults=True):
    url: str
    protocol_binding: str = "JSONRPC"
    tenant: str | None = None
    protocol_version: str = "1.0"


class AgentProvider(msgspec.Struct, rename="camel", omit_defaults=True):
    organization: str = ""
    url: str | None = None


class AgentCard(msgspec.Struct, rename="camel", omit_defaults=True):
    name: str
    description: str = ""
    supported_interfaces: list[AgentInterface] = msgspec.field(default_factory=list)
    provider: AgentProvider | None = None
    version: str = ""
    documentation_url: str | None = None
    capabilities: AgentCapabilities = msgspec.field(default_factory=AgentCapabilities)
    security_schemes: dict[str, Any] | None = None
    security_requirements: list[Any] | None = None
    default_input_modes: list[str] = msgspec.field(default_factory=list)
    default_output_modes: list[str] = msgspec.field(default_factory=list)
    skills: list[AgentSkill] = msgspec.field(default_factory=list)
    signatures: list[Any] | None = None
    icon_url: str | None = None


def new_text_part(text: str, *, media_type: str | None = None) -> Part:
    return Part(text=text, media_type=media_type)


def new_text_message(
    text: str,
    *,
    role: str = Role.USER,
    context_id: str | None = None,
    task_id: str | None = None,
    message_id: str | None = None,
    media_type: str | None = None,
) -> Message:
    return Message(
        message_id=message_id or str(uuid4()),
        role=role,
        parts=[new_text_part(text, media_type=media_type)],
        context_id=context_id,
        task_id=task_id,
    )


def new_text_artifact(
    text: str,
    *,
    name: str = "response",
    artifact_id: str | None = None,
    description: str | None = None,
    media_type: str | None = None,
) -> Artifact:
    return Artifact(
        artifact_id=artifact_id or str(uuid4()),
        name=name,
        description=description,
        parts=[new_text_part(text, media_type=media_type)],
    )


def get_text_parts(parts: list[Part]) -> list[str]:
    return [part.text for part in parts if part.text is not None]


def get_message_text(message: Message, delimiter: str = "\n") -> str:
    return delimiter.join(get_text_parts(message.parts))


def get_artifact_text(artifact: Artifact, delimiter: str = "\n") -> str:
    return delimiter.join(get_text_parts(artifact.parts))


def get_task_text(task: Task, delimiter: str = "\n") -> str:
    """Extract text from task artifacts, falling back to the final agent message."""
    parts = []
    for artifact in task.artifacts:
        text = get_artifact_text(artifact, delimiter)
        if text:
            parts.append(text)
    if parts:
        return delimiter.join(parts)
    for message in reversed(task.history):
        if message.role != Role.AGENT:
            continue
        text = get_message_text(message, delimiter)
        if text:
            return text
    status_message = task.status.message
    if status_message is not None:
        return get_message_text(status_message, delimiter)
    return ""


def wire(value: Any) -> Any:
    """Convert Structs/values into their JSON wire representation."""
    return msgspec.json.decode(msgspec.json.encode(value))


__all__ = [
    "A2A_JSON_MEDIA_TYPE",
    "A2A_VERSION",
    "AGENT_CARD_WELL_KNOWN_PATH",
    "INTERRUPTED_TASK_STATES",
    "TERMINAL_TASK_STATES",
    "AgentCapabilities",
    "AgentCard",
    "AgentInterface",
    "AgentProvider",
    "AgentSkill",
    "Artifact",
    "CancelTaskRequest",
    "GetTaskRequest",
    "ListTasksRequest",
    "ListTasksResponse",
    "Message",
    "Part",
    "Role",
    "SendMessageConfiguration",
    "SendMessageRequest",
    "SendMessageResponse",
    "StreamResponse",
    "SubscribeToTaskRequest",
    "Task",
    "TaskArtifactUpdateEvent",
    "TaskPushNotificationConfig",
    "TaskState",
    "TaskStatus",
    "TaskStatusUpdateEvent",
    "get_artifact_text",
    "get_message_text",
    "get_task_text",
    "get_text_parts",
    "new_text_artifact",
    "new_text_message",
    "new_text_part",
    "wire",
]
