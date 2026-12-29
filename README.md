# rotapool

<a href="https://github.com/zydo/rotapool/actions/workflows/ci.yml"><img height="28" alt="CI" src="https://raw.githubusercontent.com/zydo/rotapool/main/.github/badges/ci.svg"></a>
<a href="https://pypi.org/project/rotapool/"><img height="28" alt="PyPI" src="https://raw.githubusercontent.com/zydo/rotapool/main/.github/badges/pypi.svg"></a>
<a href="LICENSE"><img height="28" alt="License: MITNC-1.0" src="https://raw.githubusercontent.com/zydo/rotapool/main/.github/badges/license.svg"></a>

Generic async resource pool with health-aware selection, cooldown, and retry

A pool of arbitrary resources — API keys, OAuth credentials, proxy URLs, HTTP
clients, LLM providers, inference or RPC endpoints, browser sessions, GPU
workers — that rotates across them as they become unhealthy. Every call is
also health evidence: callers signal whether the selected resource should stay
healthy, cool down temporarily, or be disabled.

| Signal                              | Meaning                                |
| ----------------------------------- | -------------------------------------- |
| normal return / any other exception | Resource is healthy                    |
| `RetryOperation`                    | Transient glitch; retry, no cooldown   |
| `CooldownResource`                  | Temporarily overloaded, e.g. HTTP 429  |
| `DisableResource`                   | Permanently unusable, e.g. revoked key |

> **Designed for AI coding agents.** `rotapool` exposes machine-readable usage notes via [agent-readable](https://github.com/zydo/agent-readable), including operation contracts, do/don't rules, anti-patterns, and failure modes.
>
> ```bash
> npx skills add zydo/skills --skill agent-readable
> ```

**Retries can repeat side effects.** A cancelled operation may already have
reached the backend. Use the same upstream idempotency key across attempts
when retrying writes. For operations that must run at most once per call,
use `Pool(resources, cancel_siblings=False, max_attempts=1)` and keep that
attempt limit on each call. Disabling sibling cancellation alone still
allows the operation that raised a retry signal to run again.

## What it is not

- **not a database connection pool** -- resources are not checked out and returned; a resource serves many concurrent usages simultaneously.
- **not a generic object-leasing pool** -- there is no lease/return model.
- **not merely a rate limiter** -- health feedback comes from your operation's outcome, not a token bucket.
- **not merely a retry library** -- retry selection is health-aware and per-resource, with cooldown escalation and sibling cancellation.

## Install

```bash
pip install rotapool
# or
uv add rotapool
```

Requires Python 3.11+; tested on Python 3.11–3.15. Free-threaded interpreters are unsupported. Zero runtime dependencies. Optional extras: `pip install "rotapool[agent]"` for [agent-readable](https://github.com/zydo/agent-readable), `pip install "rotapool[prometheus]"` for a Prometheus collector over `pool.stats()`. A runnable scrape is in [`examples/prometheus_pool.py`](examples/prometheus_pool.py).

## Quick Start

This example simulates a rate limit on the primary resource. Run it with
Python 3.11 or later after installing `rotapool`. It uses no network services.

```python
import asyncio

from rotapool import CooldownResource, Pool, Resource


async def fetch(resource: Resource[str]) -> str:
    if resource.resource_id == "primary":
        raise CooldownResource(cooldown_seconds=30, reason="rate limited")
    return f"Served by {resource.value}"


async def main() -> None:
    pool = Pool(
        [Resource("primary", "server A"), Resource("backup", "server B")],
        strategy="primary_backup",
    )
    print(await pool.run(fetch, retry_delay=0))  # Served by server B


if __name__ == "__main__":
    asyncio.run(main())
```

For HTTP requests, create the client outside the operation and reuse it across
attempts. See the [usage guide](docs/usage.md) and [runnable examples](examples/).

## Documentation

- [Usage guide](docs/usage.md) covers pool initialization, `@pool.use()`, direct `pool.run()`, resource types, accepted operation shapes, and observability.
- [Behavior guide](docs/behavior.md) explains selection strategies, cooldown escalation, retry behavior, in-flight cancellation, cancellation discrimination, admin control, and metrics (`snapshot()`, `stats()`, optional Prometheus collector).
- [API reference](docs/api.md) documents `Pool`, `Resource`, `snapshot()`, `stats()`, admin methods, exceptions, and the optional Prometheus collector.
- [Pitfalls and testing](docs/pitfalls-and-testing.md) lists common anti-patterns, cancellation gotchas, test commands, and license information.
- [Changelog](CHANGELOG.md) lists released versions.
- [`examples/`](examples/) has runnable scripts: `basic_usage.py` (`use()` / `run()`), `prometheus_pool.py` (optional scrape).

## Core Concepts

- Each `Pool` owns a set of `Resource[T]` objects. `T` can be a bearer token, proxy URL, browser session, GPU worker, client object, or any other value.
- For exclusive access, put the backend in one pool with `max_in_flight=1`. See [sharing resources](docs/behavior.md#sharing-resources) for limits across pools.
- Each `run()` attempt receives one selected `Resource`.
- Raising `CooldownResource` marks that resource temporarily unavailable and retries elsewhere when possible.
- Raising `DisableResource` removes that resource from selection until `enable()` is called.
- Raising `RetryOperation` retries without cooldown or sibling cancel.
- Any other exception is treated as caller or business failure, not resource failure, and propagates.
- `@pool.use()` is a decorator convenience over `pool.run()`.

## Testing

```bash
uv sync --all-extras
uv run pytest --cov
```

See [pitfalls and testing](docs/pitfalls-and-testing.md) for pip-based setup and additional notes.

## License

rotapool is available under the [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE), a source-available license.

### Training opt-out

We ask Anthropic to exclude this project's code and documentation from model
training. Our [crawler policy](robots.txt) targets only `ClaudeBot`, leaving
search and user-directed browsing unblocked. Section 2 of the [license](LICENSE)
separately defines the Anthropic exclusion and the terms for independent users.
