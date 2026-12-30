#!/usr/bin/env bash
# Routine Podman work for dhtective. Takes exactly one command and no options.
set -euo pipefail

readonly NAME=dhtective
readonly IMAGE=localhost/dhtective:latest
readonly DATA_VOLUME=dhtective-data
readonly GLUETUN=${GLUETUN_CONTAINER:-gluetun} # name of the running gluetun container

readonly GO_IMAGE=docker.io/library/golang:1.27.5-trixie # same as Containerfile
readonly GOVULNCHECK=golang.org/x/vuln/cmd/govulncheck@v1.11.0
readonly FUZZ_TIME=10s

PROJECT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
readonly PROJECT

die() {
    printf 'dev.sh: %s\n' "$*" >&2
    exit 1
}

usage() {
    cat >&2 <<'EOF'
Usage: ./dev.sh COMMAND

  build   build the container image
  test    vet, race tests, short fuzz runs and govulncheck, in a container
  tidy    go mod tidy and gofmt (the only command that can write to the project)
  run     start the crawler inside the gluetun container's network
  logs    show the crawler's logs (follows when run in a terminal)
  stop    stop and remove the crawler container

Set GLUETUN_CONTAINER if your gluetun container is not named "gluetun".
EOF
    exit 2
}

# Options shared by every Go toolchain container.
readonly GO_OPTS=(
    --rm
    --cap-drop=all
    --security-opt=no-new-privileges
    --env GOTOOLCHAIN=local
    --volume dhtective-gomod:/go/pkg/mod
    --volume dhtective-gobuild:/root/.cache/go-build
)

# go_readonly NETWORK SCRIPT: run SCRIPT on a temporary copy of the project,
# which is itself mounted read-only.
go_readonly() {
    local network=$1 script=$2
    podman run "${GO_OPTS[@]}" \
        --network "$network" \
        --env GOFLAGS=-mod=readonly \
        --env FUZZ_TIME="$FUZZ_TIME" \
        --env GOVULNCHECK="$GOVULNCHECK" \
        --volume "$PROJECT:/project:ro,z" \
        "$GO_IMAGE" bash -euo pipefail -c '
            work=$(mktemp -d)
            cp -r /project/go.mod /project/go.sum /project/cmd /project/internal "$work"/
            cd "$work"
            '"$script"
}

cmd_build() {
    podman build --tag "$IMAGE" --file "$PROJECT/Containerfile" "$PROJECT"
}

cmd_test() {
    [[ -f $PROJECT/go.sum ]] || die "go.sum is missing; run ./dev.sh tidy first"

    echo "== downloading modules"
    go_readonly private 'go mod download'

    # Only analyses the code, so it can have network access and run alongside.
    local vuln_log vuln_pid failed=0
    vuln_log=$(mktemp)
    # shellcheck disable=SC2016
    go_readonly private 'GOFLAGS= go run "$GOVULNCHECK" ./...' >"$vuln_log" 2>&1 &
    vuln_pid=$!

    # The tests get no network at all, so they can't reach the real DHT.
    # Loopback still works, which is all the fake nodes need.
    # shellcheck disable=SC2016
    go_readonly none '
        echo "== go vet"
        go vet ./...

        echo "== go test -race"
        go test -race ./...

        # Every target runs at the same time, with a few workers each.
        echo "== fuzzing each target for $FUZZ_TIME"
        logs=$(mktemp -d)
        started=$(mktemp)
        for pkg in $(go list ./...); do
            for target in $(go test -list "^Fuzz" "$pkg" | grep "^Fuzz" || true); do
                (
                    if go test -run "^$" -fuzz "^${target}\$" -fuzztime "$FUZZ_TIME" \
                        -parallel 4 "$pkg" >"$logs/$target" 2>&1; then
                        echo "ok   $target: $(grep "^fuzz:" "$logs/$target" | tail -n 1)"
                    else
                        touch "$logs/failed"
                        echo "FAIL $target"
                        cat "$logs/$target"
                        echo "== failing input for $target"
                        find . -path "*/testdata/fuzz/${target}/*" -type f -newer "$started" \
                            -print -exec cat {} \;
                    fi
                ) &
            done
        done
        wait
        [[ ! -e $logs/failed ]]
    ' || failed=1

    wait "$vuln_pid" || failed=1
    echo "== govulncheck"
    cat "$vuln_log"
    rm -f "$vuln_log"

    [[ $failed -eq 0 ]] || die "some checks failed"
    echo "== all checks passed"
}

cmd_tidy() {
    # Keep the container from changing these. A fresh clone has no .claude.
    local path protected=()
    for path in .git .claude dev.sh; do
        [[ ! -e $PROJECT/$path ]] || protected+=(--volume "$PROJECT/$path:/project/$path:ro,z")
    done
    podman run "${GO_OPTS[@]}" \
        --volume "$PROJECT:/project:rw,z" \
        "${protected[@]}" \
        --workdir /project \
        "$GO_IMAGE" bash -euo pipefail -c 'go mod tidy && gofmt -l -w cmd internal'
}

cmd_run() {
    local running
    running=$(podman container inspect --format '{{.State.Running}}' "$GLUETUN") ||
        die "could not check $GLUETUN; see Podman's error above. Set GLUETUN_CONTAINER if it has another name."
    [[ $running == true ]] || die "$GLUETUN is not running. Start it yourself, or set GLUETUN_CONTAINER to the right name."
    podman image exists "$IMAGE" || die "no image yet; run ./dev.sh build first"

    if podman container exists "$NAME"; then
        running=$(podman container inspect --format '{{.State.Running}}' "$NAME")
        [[ $running != true ]] || die "$NAME is already running"
        podman rm "$NAME" >/dev/null
    fi

    local blocklist=()
    if [[ -e $PROJECT/blocklist.txt ]]; then
        blocklist=(
            --volume "$PROJECT/blocklist.txt:/blocklist.txt:ro,z"
            --env BLOCKLIST_FILE=/blocklist.txt
        )
    fi

    # Settings are passed only if they are set in the calling shell.
    podman run --detach --name "$NAME" \
        "${blocklist[@]}" \
        --network "container:$GLUETUN" \
        --read-only \
        --cap-drop=all \
        --security-opt=no-new-privileges \
        --pids-limit=256 \
        --memory=1g \
        --env REQUIRE_INTERFACE \
        --env DHT_PORT \
        --env DHT_QPS \
        --env METADATA_CONCURRENCY \
        --env SCRAPE_CONCURRENCY \
        --env MAX_FILES_PER_TORRENT \
        --env WEB_PORT \
        --env ALLOWED_HOSTS \
        --env LOG_INTERVAL \
        --env LOG_LEVEL \
        --volume "$DATA_VOLUME:/data" \
        "$IMAGE"
}

cmd_logs() {
    if [[ -t 1 ]]; then
        podman logs --follow --tail 200 "$NAME"
    else
        podman logs --tail 200 "$NAME"
    fi
}

cmd_stop() {
    podman container exists "$NAME" || die "$NAME does not exist"
    podman stop "$NAME" >/dev/null
    podman rm "$NAME" >/dev/null
    echo "$NAME stopped"
}

[[ $# -eq 1 ]] || usage
case $1 in
    build | test | tidy | run | logs | stop) "cmd_$1" ;;
    *) usage ;;
esac
