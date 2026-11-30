// Command stratrun evaluates strategies against read-only market feeds.
package main

import (
	"context"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/mgh3326/fillwire/internal/stratruncmd"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	input, writer := io.Pipe()
	// The process can exit even when an inherited stdin pipe has an idle writer.
	go func() {
		_, err := io.Copy(writer, os.Stdin)
		writer.CloseWithError(err)
	}()
	closeInput := context.AfterFunc(ctx, func() { input.CloseWithError(ctx.Err()) })
	code := stratruncmd.Run(ctx, os.Args[1:], input, os.Stdout, os.Stderr)
	closeInput()
	stop()
	os.Exit(code)
}
