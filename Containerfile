# Build stage. Keep the Go version in step with GO_IMAGE in dev.sh.
FROM docker.io/library/golang:1.27.5-trixie AS build

ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOFLAGS=-mod=readonly
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
RUN go build -trimpath -ldflags="-s -w" -o /out/dhtective ./cmd/dhtective \
    && mkdir -p /out/data

# Final stage: nothing but the static binary and an empty data directory.
FROM scratch

COPY --from=build /out/dhtective /dhtective
# A new named volume mounted here inherits this ownership.
COPY --from=build --chown=65532:65532 /out/data /data

USER 65532:65532
ENTRYPOINT ["/dhtective"]
