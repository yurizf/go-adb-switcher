// Command adbctl is the operator CLI for a running adbswitcher process.
//
// It is a thin client over the admin HTTP API documented in
// docs/INTERFACES.md §3. The CLI shape is being designed; for now it
// exposes only `version` and `help`.
package main

import (
	"flag"
	"fmt"
	"os"
)

const usage = `adbctl - operator CLI for adbswitcher

Usage:
  adbctl [--addr http://host:8081] <command> [args]

Commands (planned):
  databases list
  databases add    --name <n> --driver <d> --dsn <dsn> --max-open-conns <n>
  databases remove <name> [--drain-timeout=<sec>]
  queues
  stats
  health

Currently implemented:
  version
  help
`

func main() {
	addr := flag.String("addr", "http://127.0.0.1:8081", "admin HTTP base URL")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}

	switch args[0] {
	case "version":
		fmt.Println("adbctl 0.0.1 (skeleton)")
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q (admin endpoint: %s)\n", args[0], *addr)
		os.Exit(2)
	}
}
