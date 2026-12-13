package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// forbiddenImports could carry an order, ledger, broker-credential or token
// issuance path into the chart API. KIS quotation readers and read-only
// cache access are allowed.
var forbiddenImports = []string{
	"github.com/mgh3326/fillwire/internal/gokis",
	"github.com/mgh3326/fillwire/internal/exec",
	"github.com/mgh3326/fillwire/internal/kislive",
	"github.com/mgh3326/fillwire/internal/kismockedge",
	"github.com/mgh3326/fillwire/internal/gatewayd",
	"github.com/mgh3326/fillwire/internal/reader",
	"github.com/mgh3326/fillwire/internal/upbitpriv",
	"github.com/mgh3326/fillwire/internal/tokenfetch",
	"github.com/mgh3326/fillwire/internal/kismockws",
	"github.com/mgh3326/fillwire/internal/kiwoomws",
	"github.com/mgh3326/fillwire/internal/tossapi",
}

func TestBinaryLinksNoOrderOrCredentialPackage(t *testing.T) {
	command := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", ".")
	command.Env = append(os.Environ(), "CGO_ENABLED=0")
	output, err := command.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	linked := map[string]bool{}
	for _, dependency := range strings.Fields(string(output)) {
		linked[dependency] = true
	}
	if !linked["github.com/mgh3326/fillwire/internal/chartapi/upbitsrc"] ||
		!linked["github.com/mgh3326/fillwire/internal/dailycandle"] ||
		!linked["github.com/mgh3326/fillwire/internal/sourcepool/kissource"] ||
		!linked["github.com/mgh3326/fillwire/internal/chartapi/ussrc"] {
		t.Fatal("the scan lacks the chart packages; the check would pass vacuously")
	}
	for _, forbidden := range forbiddenImports {
		for dependency := range linked {
			if dependency == forbidden || strings.HasPrefix(dependency, forbidden+"/") {
				t.Errorf("chart-api links %s", dependency)
			}
		}
	}
}
