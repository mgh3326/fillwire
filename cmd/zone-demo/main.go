// Command zone-demo runs zone order plans on Binance Spot Demo (virtual money).
// See docs/zone-demo.md.
package main

import (
	"context"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/mgh3326/fillwire/internal/zonedemo"
)

func main() {
	os.Exit(run(os.Args[1:], os.Environ(), os.Stdout, os.Stderr, zonedemo.Connect))
}

// run ends the pass under way on SIGTERM or SIGINT and returns the exit code.
func run(args, environ []string, stdout, stderr io.Writer, connect zonedemo.Connector) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return zonedemo.Main(ctx, args, environ, stdout, stderr, connect)
}
