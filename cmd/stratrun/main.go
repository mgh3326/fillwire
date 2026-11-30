// Command stratrun evaluates strategies against read-only market feeds.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/mgh3326/fillwire/internal/stratruncmd"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	closeInput := context.AfterFunc(ctx, func() { os.Stdin.Close() })
	code := stratruncmd.Run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	closeInput()
	stop()
	os.Exit(code)
}
