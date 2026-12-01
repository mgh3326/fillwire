// Command chart-api is the chart read-through API (hk 7490). See
// internal/chartapicmd.
package main

import (
	"os"

	"github.com/mgh3326/fillwire/internal/chartapicmd"
)

func main() {
	os.Exit(chartapicmd.Run(os.Args[1:], os.Stdout, os.Stderr))
}
