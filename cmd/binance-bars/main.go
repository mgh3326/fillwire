// Command binance-bars writes closed Binance 1-minute bars (spot and USD-M
// futures, kept separate) to auto_trader's crypto_candles_1m; see
// internal/binancebarscmd. It is off unless -enabled is given.
package main

import (
	"os"

	"github.com/mgh3326/fillwire/internal/binancebarscmd"
)

func main() {
	os.Exit(binancebarscmd.Run(os.Args[1:], os.Stdout, os.Stderr))
}
