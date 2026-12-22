"""A2A protocol integration for msgflux."""

__version__ = "0.1.0"

from msgflux_a2a.client import A2AClient
from msgflux_a2a.errors import A2AClientError, A2AError
from msgflux_a2a.extension import A2AExtension
from msgflux_a2a.tool import A2AAgent
from msgflux_a2a.types import (
    AGENT_CARD_WELL_KNOWN_PATH,
    AgentCapabilities,
    AgentCard,
    AgentInterface,
    AgentSkill,
    Artifact,
    Message,
    Part,
    Role,
    SendMessageConfiguration,
    SendMessageRequest,
    StreamResponse,
    Task,
    TaskArtifactUpdateEvent,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
    get_message_text,
    get_task_text,
    new_text_message,
    new_text_part,
)

__all__ = [
    "AGENT_CARD_WELL_KNOWN_PATH",
    "A2AAgent",
    "A2AClient",
    "A2AClientError",
    "A2AError",
    "A2AExtension",
    "AgentCapabilities",
    "AgentCard",
    "AgentInterface",
    "AgentSkill",
    "Artifact",
    "Message",
    "Part",
    "Role",
    "SendMessageConfiguration",
    "SendMessageRequest",
    "StreamResponse",
    "Task",
    "TaskArtifactUpdateEvent",
    "TaskState",
    "TaskStatus",
    "TaskStatusUpdateEvent",
    "__version__",
    "get_message_text",
    "get_task_text",
    "new_text_message",
    "new_text_part",
]
