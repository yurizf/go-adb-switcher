# Go client (planned)

```go
import "github.com/yurizf/adb-switcher/clients/go/adbclient"

c, err := adbclient.New(adbclient.Options{
    SwitcherURL:  "http://adbswitcher.internal:8080",
    ListenAddr:   "0.0.0.0:0",   // ephemeral; library binds and uses resolved addr
    AdvertiseURL: "",            // optional override (e.g. behind LB/k8s service)
})
if err != nil { /* ... */ }
defer c.Close()

err = c.Submit(ctx, adbclient.Task{
    SQL:          "SELECT id, name FROM users WHERE id = $1",
    Args:         []any{42},
    Priority:     7,
    DatabaseHint: "primary",
}, func(res *adbclient.Result, err error) {
    // invoked on a background goroutine when the switcher posts the
    // result back. The user is expected to be quick or hand off to
    // their own worker pool.
})
```

The library will:
- Run an `http.Server` in a goroutine on `ListenAddr`.
- Build the `callback_url` from `AdvertiseURL` if set, else from the
  bound listener's address.
- Generate `query_uid` (UUIDv4).
- POST the envelope to `SwitcherURL/v1/tasks`.
- Hold a `map[string]func(*Result, error)` keyed by `query_uid`.
- Dispatch results from the receiver goroutine to the user's callback.

Status: not yet implemented; this README captures the intended API.
