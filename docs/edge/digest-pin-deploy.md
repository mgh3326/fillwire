# Digest-pinned Fillwire edge deployment

`scripts/edge/deploy-pull.sh` builds `Dockerfile.edge` from its Fillwire
checkout on the target host and publishes the image to the approved registry.
It reads the published manifest digest from Buildx metadata and pulls the
immutable reference before writing the systemd `EnvironmentFile`, restarting
one unit, and checking its Prometheus metrics endpoint.

## One-time unit setup

Copy and adapt the appropriate example in
`deploy/edge/systemd/broker-edge.service.example` or
`deploy/edge/systemd/gatewayd.service.example`. The absolute `EnvironmentFile` and `--env-file`
paths are placeholders: choose the existing host locations and
keep populated environment files off this public repository. The unit's
`EnvironmentFile` must be the state file managed by the script, and its
`ExecStart` must use `${IMAGE}`.

For a unit named `broker-edge.service`, the default state files are:

```text
/var/lib/broker-edge/broker-edge.service.image
/var/lib/broker-edge/broker-edge.service.image.previous
```

The current file contains exactly one line, such as
`IMAGE=ghcr.io/mgh3326/broker-edge@sha256:...`; the previous file is retained
only after a successful deployment. Create the state directory with the
ownership required by the host's service setup.

## Deploy

Use the approved Fillwire checkout and a Docker Buildx builder with registry
push access and support for publishing linux/amd64 and linux/arm64 images. The host also needs `jq`.
`BROKER_EDGE_IMAGE_REPOSITORY` defaults to `ghcr.io/mgh3326/broker-edge`.
When overriding it, use the repository in the existing image pins so those
pins stay valid for rollback. The tag defaults to `main` and names the output image. The checkout
selects the source revision. The build uses a unique staging tag. The script
promotes the requested tag only after the unit passes its health gate. If
promotion fails, the healthy unit keeps its new digest pin and the script
reports the failure. The script uses the registry credentials already
configured for the invoking user.

```sh
sudo BROKER_EDGE_IMAGE_REPOSITORY=ghcr.io/mgh3326/broker-edge scripts/edge/deploy-pull.sh broker-edge.service
sudo BROKER_EDGE_IMAGE_REPOSITORY=ghcr.io/mgh3326/broker-edge BROKER_EDGE_HEALTH_PORT=8791 scripts/edge/deploy-pull.sh gatewayd.service main
```

The port above is gatewayd's default listen port (8791); use the port of your configured `GATEWAYD_LISTEN_ADDR`.

The health gate is `GET /metrics`, defaulting to
`http://127.0.0.1:8080/metrics`. Configure a different port with
`BROKER_EDGE_HEALTH_PORT`, or a complete endpoint with
`BROKER_EDGE_HEALTH_URL`. `BROKER_EDGE_HEALTH_ATTEMPTS` (default `10`) and
`BROKER_EDGE_HEALTH_INTERVAL` (default `1` second) control retries.

On a failed gate, the script restores both state files to their pre-deploy
contents, restarts the previous digest, and gates it again. A failure of that
recovery gate is reported explicitly for operator intervention.

## First deployment with the existing SQLite store

Fillwire migrates the original `cancel_attempts` table in a single SQLite
transaction on startup. Each legacy receipt becomes attempt 1 with its
original state, error and timestamp. An existing `UNKNOWN` marker still
prevents a second broker cancel.

Pause the canary timer and other order callers before the first cutover.
With the old edge stopped, take a consistent SQLite backup of the configured
store (on the Pi, `broker-edge.sqlite3`) and record the old digest. Keep
callers paused until the Fillwire edge and its compatible canary are in place.
The image rollback script restores pins only. A pre-Fillwire image cannot
write cancels against the migrated table, even if its metrics gate passes.
If reverting to the old image during the paused cutover, stop the unit and
restore the pre-migration backup before allowing order traffic again. Once
Fillwire has accepted new writes, preserve the migrated database and use a
schema-compatible digest for rollback, so new order and cancellation markers
survive.

## Roll back

To return immediately to the recorded prior digest:

```sh
sudo BROKER_EDGE_IMAGE_REPOSITORY=ghcr.io/mgh3326/broker-edge scripts/edge/deploy-pull.sh --rollback broker-edge.service
```

Rollback swaps current and previous pins, restarts, and health-checks the
prior image. If it cannot pass the gate, the script restores and rechecks the
former current image. It refuses to act if no valid previous pin exists.

Useful non-secret configuration variables are `BROKER_EDGE_STATE_DIR`,
`BROKER_EDGE_IMAGE_REPOSITORY`, and the health-gate variables above. Unit names
and tags are input-validated; do not edit the generated `.image` files by hand.
