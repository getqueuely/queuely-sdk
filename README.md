# queuely-sdk

Fail-silent observability SDK for [Celery](https://docs.celeryq.dev/). It hooks
into Celery's signals, buffers task events in memory and ships them in batches
to a Queuely ingest endpoint over HTTP.

**Zero runtime dependencies** — only the standard library. Celery itself is the
host application's dependency, never pinned by this package.

## Install

```bash
pip install queuely-sdk
```

## Quickstart

Call `queuely.init()` in the module where your Celery app is defined, so it
runs inside every worker process:

```python
import queuely

queuely.init(
    api_key="qly_...",                                  # or QUEUELY_API_KEY
    endpoint="https://ingest.example.com/v1/events",    # or QUEUELY_ENDPOINT
    environment="production",                           # or QUEUELY_ENVIRONMENT
)
```

Without an API key the SDK disables itself — safe to leave in code paths that
run locally or in CI.

## Design principles

- **Fail-silent.** Every signal handler and network call swallows its own
  exceptions. If the ingest endpoint is down, events are dropped; the host
  application must never notice the SDK exists.
- **Never block.** Events go into a bounded in-memory buffer
  (drop-oldest on overflow) and a background daemon thread flushes them every
  `flush_interval` seconds or when `flush_at` events accumulate.
- **No payload capture by default.** Task args/kwargs are never sent; exception
  messages are truncated to 500 chars.

## Captured events

| Signal | Event state |
|---|---|
| `task_prerun` | `started` |
| `task_postrun` (SUCCESS) | `succeeded` (+ `runtime_ms`) |
| `task_failure` | `failed` (+ exception type/message) |
| `task_retry` | `retried` (+ retry count, reason) |
| `worker_ready` / `worker_shutdown` | worker `online` / `offline` |

## Development

```bash
pip install -e ".[dev]"
pytest
```
