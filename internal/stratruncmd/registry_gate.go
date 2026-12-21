package stratruncmd

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"net/url"
	"os"
	"runtime/debug"
	"slices"

	"github.com/mgh3326/fillwire/internal/exec"
)

// The auto_trader strategy registry (hk 7454) is the approval record for
// strategy execution (decision/2026-12-03/at-live-orders-by-approved-strategy):
// the operator promotes an entry to stage live, and this runner then sends
// without per-order approval. The gate re-reads the registry before every new
// entry and refuses with a closed reason when it no longer lists this strategy
// at the stage the run was started for, or lists other code.
const (
	strategyRegistryPath        = "/trading/api/strategy-registry/config"
	strategyRegistryTokenHeader = "X-Strategy-Registry-Token"

	stageMockRunning = "mock_running"
	stageLive        = "live"

	reasonStageChanged = "registry_stage_changed"
	reasonSHAMismatch  = "registry_sha_mismatch"
	reasonUnreadable   = "registry_unreadable"
)

// strategyCodeSHA is the code revision of the strategies in this binary, set
// at build time with -ldflags "-X .../stratruncmd.strategyCodeSHA=<sha>". It
// falls back to the VCS revision of a clean build. A binary without either
// matches no registry entry.
var strategyCodeSHA string

func binaryStrategySHA() string {
	if strategyCodeSHA != "" {
		return strategyCodeSHA
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	var revision, modified string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			revision = s.Value
		case "vcs.modified":
			modified = s.Value
		}
	}
	if modified == "true" {
		return ""
	}
	return revision
}

type registryStrategy struct {
	ID      string   `json:"strategy_id"`
	SHA     string   `json:"code_sha"`
	Markets []string `json:"markets"`
	Stage   string   `json:"stage"`
}

type registrySnapshot struct {
	Market     string             `json:"market"`
	BudgetKRW  string             `json:"market_budget_krw"`
	Strategies []registryStrategy `json:"strategies"`
}

type registryGate struct {
	read   func(context.Context) (registrySnapshot, error)
	market string // the level plans market the entry must list
	id     string
	sha    string
	stages []string // stages this run may send at
}

// registryStagesFor is the registry stage a run mode may send at. Shadow sends
// nothing, so either approved stage keeps it running; mock reaches only mock
// venues and live only the live account.
func registryStagesFor(mode string) []string {
	switch mode {
	case "mock":
		return []string{stageMockRunning}
	case "live":
		return []string{stageLive}
	}
	return []string{stageMockRunning, stageLive}
}

func newRegistryGate(opts options) (*registryGate, error) {
	market := opts.planMarket()
	if opts.planSource() == plansSourceDB {
		if opts.strategyID == "" || opts.direct == nil || opts.strategyRegistry != "" || opts.strategyRegistryTokenEnv != "" {
			return nil, errors.New("strategy registry requires -strategy-id with -plans-source db")
		}
		return &registryGate{
			market: market, id: opts.strategyID, sha: binaryStrategySHA(), stages: registryStagesFor(opts.mode),
			read: func(ctx context.Context) (registrySnapshot, error) {
				snap, err := opts.direct.registryConfig(ctx, market)
				if err != nil {
					return registrySnapshot{}, err
				}
				if snap.Market != market {
					return registrySnapshot{}, errors.New("invalid strategy registry response")
				}
				return normalizeRegistrySnapshot(snap), nil
			},
		}, nil
	}
	u, err := url.Parse(opts.strategyRegistry)
	token := os.Getenv(opts.strategyRegistryTokenEnv)
	if err != nil || opts.strategyID == "" || opts.strategyRegistryTokenEnv == "" || token == "" ||
		u.EscapedPath() != strategyRegistryPath || u.RawQuery != "" || u.ForceQuery {
		return nil, errors.New("strategy registry requires -strategy-registry-url (path " + strategyRegistryPath +
			"), -strategy-id and a set -strategy-registry-token-env")
	}
	q := url.Values{"market": {market}}
	u.RawQuery = q.Encode()
	endpoint := u.String()
	return &registryGate{
		market: market, id: opts.strategyID, sha: binaryStrategySHA(), stages: registryStagesFor(opts.mode),
		read: func(ctx context.Context) (registrySnapshot, error) {
			data, err := readRegistry(ctx, endpoint, "", token, strategyRegistryTokenHeader)
			if err != nil {
				return registrySnapshot{}, err
			}
			var snap registrySnapshot
			if json.Unmarshal(data, &snap) != nil || snap.Market != market {
				return registrySnapshot{}, errors.New("invalid strategy registry response")
			}
			return normalizeRegistrySnapshot(snap), nil
		},
	}, nil
}

// check reads the registry and returns "" when a new entry may be sent, else
// the closed refusal reason. Every failure to establish approval refuses.
func (g *registryGate) check(ctx context.Context) string {
	snap, err := g.read(ctx)
	if err != nil {
		return reasonUnreadable
	}
	var found *registryStrategy
	for i := range snap.Strategies {
		if s := &snap.Strategies[i]; s.ID == g.id {
			if found != nil {
				return reasonUnreadable // ambiguous record
			}
			found = s
		}
	}
	switch {
	case found == nil || !slices.Contains(found.Markets, g.market) || !slices.Contains(g.stages, found.Stage):
		return reasonStageChanged
	case g.sha == "" || found.SHA != g.sha:
		return reasonSHAMismatch
	}
	return ""
}

// accountLimit passes the registry's market budget through to the existing
// account cap: the smaller of the two applies. An unreadable or malformed
// registry leaves the cap as it is; the per-send check still fails closed.
func (g *registryGate) accountLimit(ctx context.Context, limit int64) int64 {
	snap, err := g.read(ctx)
	budget := decimal(snap.BudgetKRW)
	if err != nil || budget == nil || budget.Sign() <= 0 {
		return limit
	}
	whole := new(big.Int).Quo(budget.Num(), budget.Denom())
	if !whole.IsInt64() || whole.Sign() <= 0 {
		return limit
	}
	if krw := whole.Int64(); limit == 0 || krw < limit {
		return krw
	}
	return limit
}

// gatedLevelGateway lets the registry veto new entries of the level executor.
// Cancels and exit sells only reduce exposure and always go through, so a
// registry outage or revocation never strands an open position.
type gatedLevelGateway struct {
	levelGateway
	gate *registryGate
}

func (g gatedLevelGateway) send(i int, child exec.Child) (exec.Outcome, error) {
	if i == entryLeg && child.Action == exec.ActSubmit {
		switch reason := g.gate.check(context.Background()); reason {
		case "":
		case reasonUnreadable:
			// Unknown, not refused: the reservation stays pending and is sent
			// again under the same key once the registry answers.
			return exec.Outcome{}, errors.New(reason)
		default:
			return exec.Outcome{Key: child.Key, Status: exec.StatusRefused, Reason: reason}, nil
		}
	}
	return g.levelGateway.send(i, child)
}
