package systemd

import (
	"os"
	"strings"
	"testing"
)

func TestEventSchedulerUnitExample(t *testing.T) {
	unit, err := os.ReadFile("event-scheduler.service.example")
	if err != nil {
		t.Fatal(err)
	}
	text := string(unit)
	for _, required := range []string{
		"EnvironmentFile=/etc/fillwire/event-scheduler.image",
		"/usr/bin/infisical run",
		"/usr/bin/docker run --rm --name event-scheduler --network host --entrypoint /usr/local/bin/event-scheduler",
		"-e FILLWIRE_EVENT_SCHEDULER_DSN",
		"-e AT_MARKETDATA_WRITER_DSN",
		"--volume /etc/fillwire/event-scheduler.toml:/etc/fillwire/event-scheduler.toml:ro",
		"--volume /etc/fillwire/market-calendar.json:/etc/fillwire/market-calendar.json:ro",
		"${IMAGE} -config /etc/fillwire/event-scheduler.toml",
		"Restart=on-failure",
	} {
		if !strings.Contains(text, required) {
			t.Errorf("unit is missing %q", required)
		}
	}
	if strings.Contains(text, "--env-file") || strings.Contains(text, "DSN=") || strings.Contains(text, "postgres://") {
		t.Fatal("unit contains a secret value or env-file")
	}
}
