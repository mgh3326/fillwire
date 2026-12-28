# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.27-bookworm AS build

ARG TARGETOS=linux
ARG TARGETARCH

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

# Copy only the source needed by cmd/fillwire, cmd/stratrun, cmd/event-scheduler,
# cmd/zone-demo and cmd/bracketrun; no config or credential files
# are included in the image build context or final runtime layer.
COPY cmd ./cmd
COPY internal ./internal
COPY execution_contracts ./execution_contracts

RUN GOMAXPROCS=4 CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -p=4 -trimpath -ldflags='-s -w -buildid=' -o /out/fillwire ./cmd/fillwire && \
    GOMAXPROCS=4 CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -p=4 -trimpath -ldflags='-s -w -buildid=' -o /out/stratrun ./cmd/stratrun && \
    GOMAXPROCS=4 CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -p=4 -trimpath -ldflags='-s -w -buildid=' -o /out/event-scheduler ./cmd/event-scheduler && \
    GOMAXPROCS=4 CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -p=4 -trimpath -ldflags='-s -w -buildid=' -o /out/zone-demo ./cmd/zone-demo && \
    GOMAXPROCS=4 CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -p=4 -trimpath -ldflags='-s -w -buildid=' -o /out/bracketrun ./cmd/bracketrun

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/fillwire /usr/local/bin/fillwire
COPY --from=build /out/stratrun /usr/local/bin/stratrun
COPY --from=build /out/event-scheduler /usr/local/bin/event-scheduler
COPY --from=build /out/zone-demo /usr/local/bin/zone-demo
COPY --from=build /out/bracketrun /usr/local/bin/bracketrun

# stratrun, zone-demo and bracketrun are run with --entrypoint (docs/stratrun.md,
# docs/zone-demo.md, docs/bracket-run.md).
# No configuration is embedded. Mount a generic config and pass -config at run time.
ENTRYPOINT ["/usr/local/bin/fillwire"]
