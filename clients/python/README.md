# Python asyncio client (planned)

```python
from adbclient import Client, Task

async def main():
    async with Client(
        switcher_url="http://adbswitcher.internal:8080",
        listen_host="0.0.0.0",
        listen_port=0,
        advertise_url=None,         # optional; defaults to bound addr
    ) as c:
        async def on_result(result, error):
            if error:
                print("query failed:", error)
                return
            for row in result.rows:
                print(row)

        await c.submit(
            Task(
                sql="SELECT id, name FROM users WHERE id = $1",
                args=["42"],
                priority=7,
                database_hint="primary",
            ),
            on_result,
        )

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
```

The library will:
- Run an `aiohttp.web` application on `(listen_host, listen_port)`.
- Build the `callback_url` from `advertise_url` if set, else from the
  bound socket.
- Generate `query_uid` (UUIDv4).
- POST the envelope to `{switcher_url}/v1/tasks` using `aiohttp.ClientSession`.
- Hold an `asyncio`-friendly `dict[str, Callable]` keyed by `query_uid`.
- Dispatch results from the aiohttp request handler to the user's
  awaitable callback.

Status: not yet implemented; this README captures the intended API.
