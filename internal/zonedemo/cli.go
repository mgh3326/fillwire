package zonedemo

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/exitcode"
)

const usage = "usage: zone-demo -signal FILE -state DIR [-send]"

// Connector builds the exchange client from the environment.
type Connector func(environ map[string]string) (Exchange, error)

// Connect is the Spot Demo client; it takes its credentials from environ only.
func Connect(environ map[string]string) (Exchange, error) {
	client, err := binancespotdemo.New(environ, binancespotdemo.Options{})
	if err != nil {
		return nil, err
	}
	return client, nil
}

// Main runs the command until ctx is done, or for one dry pass, and returns its
// exit code. environ is as os.Environ gives it.
func Main(ctx context.Context, args, environ []string, stdout, stderr io.Writer, connect Connector) int {
	flags := flag.NewFlagSet("zone-demo", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {
		fmt.Fprintln(stderr, usage)
		flags.PrintDefaults()
	}
	signal := flags.String("signal", "", "factortrail's zone report `file` (required)")
	state := flags.String("state", "", "existing state `directory` for the journal and results.json (required)")
	send := flags.Bool("send", false, "send orders to Binance Spot Demo; without it, one dry pass")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitcode.OK
		}
		return exitcode.Usage
	}
	if *signal == "" || *state == "" || flags.NArg() > 0 {
		fmt.Fprintln(stderr, usage)
		return exitcode.Usage
	}
	if info, err := os.Stat(*state); err != nil || !info.IsDir() {
		fmt.Fprintf(stderr, "zone-demo: -state %q is not an existing directory\n", *state)
		return exitcode.Usage
	}

	log := slog.New(slog.NewJSONHandler(stdout, nil))
	environment := map[string]string{}
	for _, entry := range environ {
		name, value, _ := strings.Cut(entry, "=")
		environment[name] = value
	}
	client, err := connect(environment)
	if err != nil {
		log.Error("start", "error", err.Error())
		return exitcode.Config
	}
	options := Options{Signal: *signal, State: *state, Out: stdout}
	if !*send {
		if err := DryRun(ctx, options, client); err != nil {
			log.Error("dry run", "error", err.Error())
			return exitcode.Failure
		}
		return exitcode.OK
	}
	return trade(ctx, options, client, log)
}

// trade opens the journal and runs passes that send orders.
func trade(ctx context.Context, options Options, client Exchange, log *slog.Logger) int {
	runner, err := Open(ctx, options, client)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return exitcode.OK // a signal came while the filters were read
		}
		log.Error("start", "error", err.Error())
		return exitcode.Failure
	}
	err = runner.Run(ctx)
	if closeErr := runner.Close(); closeErr != nil {
		err = errors.Join(err, closeErr)
	}
	if err != nil {
		log.Error("stopped", "error", err.Error())
		return exitcode.Failure
	}
	return exitcode.OK
}
