package chartapicmd

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/alpacachart"
)

// The chart API never builds ALPACA, even when a gate entry names it.
func TestEquityGateRefusesAlpacaAsComparisonOnly(t *testing.T) {
	_, err := equityOptions{}.candidate(sourcepool.SourceAlpaca, nil, nil, time.Now, os.Getenv)
	if !errors.Is(err, alpacachart.ErrComparisonOnly) {
		t.Fatalf("candidate(ALPACA) err = %v, want ErrComparisonOnly", err)
	}
}
