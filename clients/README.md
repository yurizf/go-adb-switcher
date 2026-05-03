# Client libraries

The switcher's wire contract is plain HTTP+JSON
(see [`../docs/INTERFACES.md`](../docs/INTERFACES.md)). Any HTTP-capable
language can integrate with it directly. These subdirectories will hold
small idiomatic wrappers that:

1. Accept a SQL string + priority + user callback function.
2. Generate the `query_uid`.
3. Run an HTTP server in the background to receive result POSTs.
4. POST the task envelope to the switcher's ingress.
5. Dispatch incoming results to the user callback, keyed by `query_uid`.

## Planned clients

| Language | Subdir       | HTTP server | Async model    | Status   |
|----------|--------------|-------------|----------------|----------|
| Go       | `clients/go` | `net/http`  | goroutines     | TBD      |
| Python   | `clients/python` | `aiohttp` | `asyncio`     | TBD      |

## Design notes shared across clients

- **`query_uid`** is generated client-side (UUIDv4) so users can correlate
  before the switcher returns its 202.
- **Pending callback table** is `{query_uid → user_callback}`. Entries
  expire after a configurable timeout to avoid leaking memory if the
  switcher never delivers.
- **Callback URL discovery.** The library binds its receiver server to a
  user-supplied address (default `0.0.0.0:0`) and uses the resolved
  `host:port` as the `callback_url` it sends in each task envelope. It is
  the user's responsibility to ensure the switcher can reach that
  address.
- **Auth.** None in v1, matching the switcher's v1 contract.
- **Errors.** Result `status != "ok"` is surfaced to the user callback as
  a typed error so the user can decide what to do.
