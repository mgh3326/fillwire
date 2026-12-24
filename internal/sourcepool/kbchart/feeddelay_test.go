package kbchart

import (
	"testing"

	"github.com/mgh3326/fillwire/internal/sourcepool"
)

func TestOnlyTheUSFeedDeclaresADelay(t *testing.T) {
	source := &Source{}
	if got := sourcepool.FeedDelay(source, sourcepool.PoolUSRegular); got != usFeedDelay {
		t.Fatalf("US delay = %s, want %s", got, usFeedDelay)
	}
	if got := sourcepool.FeedDelay(source, sourcepool.PoolKRXRegular); got != 0 {
		t.Fatalf("KRX delay = %s, want none", got)
	}
}
