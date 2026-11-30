// Command kr-minute-compare compares fillwire's KR minute rows with the rows
// auto_trader's Python collector wrote (hk 7492). See internal/krcomparecmd.
package main

import (
	"os"

	"github.com/mgh3326/fillwire/internal/krcomparecmd"
)

func main() {
	os.Exit(krcomparecmd.Run(os.Args[1:], os.Stdout, os.Stderr))
}
