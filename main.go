// mongodb-ops-mcp is a read-only Model Context Protocol server that gives an
// agent curated MongoDB diagnostics across a multi-cluster fleet. Every tool
// resolves a server_name through the MariaDB CMDB, runs bounded read-only
// commands, and returns a size-capped JSON envelope. See SPEC.md.
package main

import (
	"fmt"
	"os"

	"github.com/sriharip316/mongodb-ops-mcp/internal/app"
)

// version is set at build time via -ldflags "-X main.version=...".
var version = "dev"

func main() {
	// In stdio mode stdout carries the MCP frames, so nothing here may print
	// to it; the server logs to stderr.
	if err := app.Run(os.Args[1:], version); err != nil {
		fmt.Fprintln(os.Stderr, "mongodb-ops-mcp:", err)
		os.Exit(1)
	}
}
