### THE WHAT

When I was working for AOL, in its best years at the peak we had up to 10,000,000 simultaneously logged users.
So, how could we sustain such a load? By employing absolutely asynchronous architecture: server would "send and forget" messages.
If reply (in a very broad sense, could have been coming from any other server eventually) was needed, it would trigger 
a callback in the server that sent the initial message. And some context pertinent to the initial outgoing message stored in some cache
would be passed to that callback along with the reply msg body.
It was what today is called a framework. 

This asynchronous approach especially paid off with Databases. 
Had AOL used the typical - mesh of synchronous servers to databases connections - approach, 
users login alone would have brought the databases down.

So, how it was implemented? The database farm was fronted by a server called ADBSwitcher, which stands for
Asynchronous Database Switcher. The details of it can be found in [this AOL patent](https://patentimages.storage.googleapis.com/32/02/e0/89908c309258b2/US6292800.pdf),
which has luckily expired. But in the nutshell:
- a server would send a msg with a request for a DB operation to the ADBSwitcher
- ADBSwitcher has several queues of different priority where he puts the incoming SQL
- When its time comes, that SQL is read from the queue and sent to DB for execution
- The results are sent back to the server that initiated the request.

# ADB Switcher

An **Asynchronous Database Switcher** written in Go. Sits between client
applications and a fleet of databases, accepts SQL-bearing tasks over HTTP,
queues them by priority, throttles execution to keep the databases from being
pegged, and pushes JSON result sets back to a client-supplied callback URL.

Inspired by US Patent 6,292,800 (Eldreth / AOL, 1999) — generalized for
modern Go runtimes, HTTP+JSON wire formats, and dynamic database membership.

> Status: **design / skeleton phase**. Interfaces and code stubs are in place;
> no end-to-end execution path is wired up yet.

## Documentation

Read these in order:

1. [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — components, data flow,
   concurrency model.
2. [`docs/INTERFACES.md`](docs/INTERFACES.md) — HTTP+JSON contracts for
   ingress, callbacks, and admin.
3. [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md) — process layout, runtime
   topology, configuration, lifecycle.
4. [`docs/SCALING.md`](docs/SCALING.md) — vertical & horizontal scaling,
   throttling design, HA story.
5. [`docs/DECISIONS.md`](docs/DECISIONS.md) — Architecture Decision Record
   log (ADRs).

## Repository layout

```
adb-switcher/
├── cmd/
│   ├── adbswitcher/        # daemon entrypoint
│   └── adbctl/             # admin CLI
├── internal/
│   ├── config/             # YAML config loader
│   ├── task/               # Task / Result domain types
│   ├── queue/              # priority queue interface + in-memory impl
│   ├── dispatcher/         # priority-aware scheduler
│   ├── registry/           # dynamic database registry
│   ├── pool/               # *sql.DB lifecycle wrapper
│   ├── engine/             # execution engine + throttling
│   ├── callback/           # HTTP result sender
│   ├── ingress/            # task submission HTTP server
│   ├── admin/              # admin HTTP server
│   ├── metrics/            # Prometheus metrics
│   └── server/             # composition root (wires everything)
├── clients/
│   ├── go/                 # Go client library (TBD)
│   └── python/             # Python asyncio client library (TBD)
├── configs/
│   └── example.yaml
├── docs/
└── Makefile
```

## Quick build (once Go is installed)

```bash
make build       # builds bin/adbswitcher and bin/adbctl
make run         # runs adbswitcher with configs/example.yaml
make test        # runs go test ./...
make lint        # go vet + staticcheck if installed
```

If Go is not installed:

```bash
sudo snap install go --classic     # or: sudo apt install golang-go
```

This project targets **Go 1.22+** (uses `http.ServeMux` method patterns).

## License

TBD.
