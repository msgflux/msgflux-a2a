# msgflux-a2a

Agent2Agent (A2A) protocol integration for
[msgflux](https://github.com/msgflux/msgflux).

The package is an optional service extension and client for msgflux. It
implements A2A 1.0 JSON-RPC over HTTP/SSE using `msgspec` and `httpx2`.

## Install

```bash
uv add msgflux-a2a
```

During development against a local msgflux checkout, install that checkout
editable before installing this package:

```bash
uv pip install -e "../msgflux[service]"
uv pip install -e .
```

Requires `msgflux>=1.0.0rc7`, which includes the service extension API and raw query route access.

## Expose a msgflux Agent as an A2A Server

The package registers the `a2a` service extension through the
`msgflux.service_extensions` entry point. Installing it does not expose any
endpoint; select it explicitly in the local service configuration:

```toml
[service_extensions.a2a]
options = { agent_id = "main", store_path = "~/.msgflux/runtime/a2a.sqlite3" }
```

Or attach it programmatically to an existing `AgentService` HTTP app:

```python
from msgflux.runtime.service.http import create_service_app
from msgflux_a2a import A2AExtension

app = create_service_app(
    service,
    token="secret",
    extensions=[
        A2AExtension(
            agent_id="main",
            description="My msgflux agent",
            version="0.1.0",
            store_path="/tmp/a2a.sqlite3",
        )
    ],
)
```

The extension exposes:

- `GET /.well-known/agent-card.json` — Agent Card announcing both the
  `JSONRPC` and `HTTP+JSON` 1.0 interfaces.
- `POST /a2a` — A2A JSON-RPC methods: `SendMessage`,
  `SendStreamingMessage`, `GetTask`, `ListTasks`, `CancelTask`,
  `SubscribeToTask`.
- HTTP+JSON/REST endpoints under `/a2a` (configurable with `rest_path`):
  - `POST /a2a/message:send`
  - `POST /a2a/message:stream` (SSE)
  - `GET /a2a/tasks/{id}`
  - `GET /a2a/tasks`
  - `POST /a2a/tasks/{id}:cancel`
  - `POST /a2a/tasks/{id}:subscribe` (SSE; `GET` is also accepted)
- SSE responses for streaming methods in both bindings.

Extension routes inherit the service's bearer authentication. Clients should
send `A2A-Version: 1.0`; unsupported versions return `VersionNotSupportedError`
in the native envelope of the selected binding. The current version supports
text parts only; file/raw/data parts return
`ContentTypeNotSupportedError` (`-32005`). Continuing an existing non-terminal
task is not supported yet; follow-up requests with the same `contextId` and no
`taskId` create a new task in the same msgflux thread.

## Client and Tool

```python
from msgflux_a2a import A2AClient

async with await A2AClient.discover(
    "http://127.0.0.1:8765",
    token="secret",
) as client:
    card = await client.get_agent_card()
    task = await client.send_message("Explain this project briefly")
    print(task.status.state)
```

`discover()` only reuses `token` and `headers` when the Agent Card
advertises a JSON-RPC URL on the same origin as the discovery URL. Pass
`allow_cross_origin=True` only when the card is trusted to delegate to another
origin.

For msgflux Agents, `A2AAgent` is a plain callable tool. Pass `name` when
exposing more than one remote agent in the same `tools` list:

```python
import msgflux as mf
import msgflux.nn as nn
from msgflux_a2a import A2AAgent

class Coordinator(nn.Agent):
    model = mf.Model.chat_completion("openai/gpt-4.1-mini")
    tools = [
        A2AAgent(
            "http://127.0.0.1:8765",
            name="research_a2a_agent",
            token="secret",
        )
    ]
```

## Current Scope

- A2A 1.0 JSON-RPC and HTTP+JSON/REST transports with Agent Card discovery.
- Text messages, task snapshots, streaming artifact/status updates, listing,
  cancellation, and task subscription.
- No push notifications, extended Agent Card, gRPC binding, or A2A 0.3
  compatibility yet.
