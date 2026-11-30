package sourcepool

import (
	"fmt"
	"time"
)

// Config is the [source_pool] table a writer or the chart API embeds. Every
// switch is off by default, and a gate entry is the only way a non-KIS source
// serves a pool.
//
//	[source_pool]
//	enabled = true
//	kis = true
//	kiwoom = true
//	[[source_pool.gate]]
//	source = "KIWOOM"
//	pool = "krx_regular"
//	state = "passed"
//	report = "/var/lib/fillwire/sourcepool/kiwoom-krx_regular.json"
type Config struct {
	Enabled bool `toml:"enabled"`
	KIS     bool `toml:"kis"`
	Kiwoom  bool `toml:"kiwoom"`
	KB      bool `toml:"kb"`
	NH      bool `toml:"nh"`
	Toss    bool `toml:"toss"`

	Gate []GateEntry `toml:"gate"`

	// SlowAfter and MaxWait are Go durations ("20s"); empty takes the
	// defaults.
	SlowAfter   string `toml:"slow_after"`
	MaxWait     string `toml:"max_wait"`
	SampleSize  int    `toml:"crosscheck_sample_size"`
	DemoteAfter int    `toml:"crosscheck_demote_after"`
}

// Sources returns the labels of the switched-on sources.
func (c Config) Sources() []string {
	var out []string
	for _, s := range []struct {
		on   bool
		name string
	}{{c.KIS, SourceKIS}, {c.Kiwoom, SourceKiwoom}, {c.KB, SourceKB}, {c.NH, SourceNH}, {c.Toss, SourceToss}} {
		if s.on {
			out = append(out, s.name)
		}
	}
	return out
}

// Validate refuses a configuration that cannot run. A disabled pool may hold
// anything; it is never read.
func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	if !c.KIS {
		return fmt.Errorf("%w: the pool needs KIS, the reference source", ErrConfig)
	}
	on := map[string]bool{}
	for _, name := range c.Sources() {
		on[name] = true
	}
	for _, entry := range c.Gate {
		if !on[entry.Source] {
			return fmt.Errorf("%w: gate entry for %q, which is not switched on", ErrConfig, entry.Source)
		}
		if !entry.Pool.Valid() {
			return fmt.Errorf("%w: gate entry pool %q", ErrConfig, entry.Pool)
		}
	}
	for _, raw := range []string{c.SlowAfter, c.MaxWait} {
		if raw == "" {
			continue
		}
		if d, err := time.ParseDuration(raw); err != nil || d <= 0 {
			return fmt.Errorf("%w: duration %q", ErrConfig, raw)
		}
	}
	if c.SampleSize < 0 || c.DemoteAfter < 0 {
		return fmt.Errorf("%w: cross-check sizes must not be negative", ErrConfig)
	}
	return nil
}
