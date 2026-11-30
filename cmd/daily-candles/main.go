package main

import (
	"os"

	"github.com/mgh3326/fillwire/internal/dailycandlecmd"
)

func main() {
	os.Exit(dailycandlecmd.Run(os.Args[1:], os.Stdout, os.Stderr))
}
