# Pitfalls and Testing

## Anti-pattern: Doing the Real Work Outside `run()`

The pool only sees what happens inside the operation. Returning a client or handle from `run()` and using it afterwards means every later failure is invisible -- the attempt is already recorded as success and the cooldown counter was reset.

```python
# WRONG -- the actual API call is outside the pool's view.
client = await pool.run(lambda r: build_client(r.value))
response = await client.get("/things")  # invisible to pool
```

```python
# RIGHT -- the call lives inside the operation, so 429s reach the pool.
async def fetch(resource):
    client = build_client(resource.value)
    try:
        return await client.get("/things")
    except RateLimited as e:
        raise CooldownResource(cooldown_seconds=e.retry_after)

response = await pool.run(fetch)
```

Return only plain values, such as bytes, dicts, or dataclasses, from operations. For N backend calls, make N `run()` invocations.

## Don't

- **Don't raise `CooldownResource` for business errors** such as 404 or validation failures. The next resource will return the same error and burn the retry budget for nothing -- these belong in normal exceptions or return values.
- **Don't catch and swallow exceptions inside the operation.** The pool needs to see `CooldownResource` / `DisableResource` to update health; swallowing them turns rate limits into invisible successes.
- **Don't mutate `Resource` fields from outside the pool.** `status`, `cooldown_until`, `last_acquired_at`, and `consecutive_cooldown` are framework-owned lifecycle state. For administrative control, use `await pool.add(id, value)` / `await pool.enable(id)` / `await pool.disable(id)` / `await pool.remove(id)` instead.
- **Keep each pool and its resources on one asyncio event loop.** Use one pool for an exclusive backend. See [sharing resources](behavior.md#sharing-resources) for using different selection strategies on the same loop.
- **Prevent accidental replays.** For writes without upstream deduplication, set `cancel_siblings=False` and `max_attempts=1`. A retry signal from the operation itself can still replay the write if the attempt budget permits.

## Gotcha: Cancellation Only Hits Younger Siblings

When a resource raises `CooldownResource` or `DisableResource`, the framework cancels younger in-flight usages on that resource and retries them elsewhere. Older usages are left to run to completion -- they may already have side effects upstream that you cannot unwind.

The pool retries when the operation handle accepts a sibling cancellation and raises `asyncio.CancelledError`. Caller cancellation and an operation's independent cancellation propagate. When a sibling cancellation exhausts the attempt budget, the `PoolExhausted` message identifies the triggering `CooldownResource` or `DisableResource`.

Since 0.6.0 (Python 3.11+), an outer cancellation propagates even when it lands in the same event-loop turn as a sibling cancellation. The caller task's `Task.cancelling()` count distinguishes that request from cancellation of the operation handle; sibling cancellation alone still retries.

## Testing

```bash
# pip (>= 25.1 for --group). The dev group includes prometheus_client so
# collector tests run; the prometheus extra is for applications, not tests.
pip install -e . --group dev
pytest

# uv (default groups include dev; --all-extras pulls agent + prometheus)
uv sync --all-extras
uv run pytest
```

### Operation shapes

The shared [`ops` fixture](../tests/conftest.py) runs the same test body
with a coroutine, a plain awaitable and an `asyncio.Future`. This applies to
pool behavior, concurrency regressions, Prometheus scrapes and conformance
scenarios. When adding an operation test, accept `ops: Ops` and pass
`ops.op(body)` to `pool.run()`. Keep assertions common to all three forms.
For sibling cancellation, check that a plain awaitable finishes naturally
because it has no cancellation handle.

### Conformance scenarios

The full suite runs [the checked-in scenarios](../conformance/scenarios.yaml)
for failover, recovery and resource replacement. To run a different set,
point `ROTAPOOL_SCENARIOS` at a YAML file with a nonempty `scenarios` list.
Relative paths resolve from the directory where you run pytest.

```bash
ROTAPOOL_SCENARIOS=/path/to/scenarios.yaml uv run pytest tests/test_conformance.py
```

An explicit missing file fails collection. With the variable unset, pytest
looks for `conformance/scenarios.yaml` at the repository root and skips the
scenario table if that file is absent.

## License

rotapool is available under the [MIT + NO CLAUDE License (MITNC-1.0)](../LICENSE), a source-available license.
