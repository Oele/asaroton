#!/usr/bin/env bash
# Build the Complement image for Asaroton and run the conformance suite.
# Usage: scripts/complement.sh [go test args...]   e.g. scripts/complement.sh -run TestVersionStructure
# Tests listed in tests/complement/expected-failures.txt are skipped unless COMPLEMENT_ALL=1.
# COMPLEMENT_DATABASE=sqlite or mysql tests the build with that pilot feature on that storage
# (default: postgres).
set -euo pipefail
cd "$(dirname "$0")/.."
REPO=$PWD
COMPLEMENT_DIR=${COMPLEMENT_DIR:-$HOME/src/complement}

# An isolated retry can name the package that contained the test in the full run.
# Keep the normal package set when the launcher cannot identify a unique match.
valid_retry_package() {
    local LC_ALL=C
    [[ $1 =~ ^\./tests(/[a-zA-Z0-9_-]+)*$ ]]
}
retry_package=${ASAROTON_COMPLEMENT_RETRY_PACKAGE:-}
if [[ -n $retry_package ]]; then
    if ! valid_retry_package "$retry_package" || [[ ${COMPLEMENT_ENABLE_DIRTY_RUNS:-} != 0 ]]; then
        echo "ASAROTON_COMPLEMENT_RETRY_PACKAGE requires one package in ./tests and COMPLEMENT_ENABLE_DIRTY_RUNS=0" >&2
        exit 2
    fi
fi

# One image tag per checkout (the directory's name), so that runs from two worktrees, or the
# nightly run beside a daytime one, never test each other's build under a shared tag.
checkout_tag() {
    printf %s "${1##*/}" | tr 'A-Z' 'a-z' | tr -c 'a-z0-9_.-' '-' | cut -c1-100
}
CHECKOUT_TAG=$(checkout_tag "$REPO")
# The SQLite and MySQL images of a checkout are tagged CHECKOUT.sqlite and CHECKOUT.mysql,
# beside the PostgreSQL one.
DATABASE=${COMPLEMENT_DATABASE:-postgres}
case $DATABASE in
postgres) BUILD_ARGS=(); TAG_SUFFIX= ;;
sqlite | mysql)
    BUILD_ARGS=(--build-arg "ASAROTON_FEATURES=$DATABASE-pilot" --build-arg "ASAROTON_DATABASE=$DATABASE")
    TAG_SUFFIX=.$DATABASE
    ;;
*) echo "COMPLEMENT_DATABASE must be postgres, sqlite or mysql" >&2; exit 2 ;;
esac
IMAGE=${IMAGE:-complement-asaroton:${CHECKOUT_TAG:-latest}$TAG_SUFFIX}
# Docker and Complement's Docker client find a rootless daemon through DOCKER_HOST, which a
# login shell sets but cron does not: without it both go to /var/run/docker.sock and are
# refused, and every test fails at setup. Use this user's rootless socket when there is one.
if [ -z "${DOCKER_HOST:-}" ] && [ -S "/run/user/$(id -u)/docker.sock" ]; then
    export DOCKER_HOST="unix:///run/user/$(id -u)/docker.sock"
fi

# Two Complement runs on one Docker daemon remove each other's homeserver containers and both
# fail with "connection refused". Wait for a run that is already going instead. The lock is
# inherited by go test and its test binaries, so it also covers a run whose parent was killed.
exec 9>"/tmp/asaroton-complement-$(id -u).lock"
flock 9

# Containers and networks of an earlier run that did not end cleanly (killed, timed out): its
# dirty deployments keep their fixed names, and every dirty deployment of those packages in this
# run, rerun included, would fail with "Conflict. The container name ... is already in use".
# No other run is going (the lock above), and only Complement's own names are touched: other
# labs share this Docker daemon. This does not help within a run: when a dirty container fails
# to start (a port clash in rootless Docker), Complement keeps it, and the rest of that package's
# dirty tests fail the same way (88 on 2026-12-03); the rerun of failed tests absorbs that.
docker ps -a --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^complement_/ { print $1 }' \
  | xargs -r docker rm -f >/dev/null || echo "complement.sh: removing old Complement containers failed" >&2
docker network ls --format '{{.ID}} {{.Name}}' | awk '$2 ~ /^complement_/ { print $1 }' \
  | xargs -r docker network rm >/dev/null 2>&1 || true

DOCKER_BUILDKIT=1 docker build -q "${BUILD_ARGS[@]}" -t "$IMAGE" -f tests/complement/Dockerfile . >/dev/null
echo "built $IMAGE"
# The images of checkouts that are gone: nothing removed their tags, so after a few weeks of
# worktrees 136 of them held about 60 GB on the disk that also holds the live database, and the
# builder prune below could not shrink a cache that those images still referenced (2026-12-18).
# Keep this run's tag and the tag of every checkout the repository still has (the nightly and
# weekly runs use worktrees of it too); remove the other complement-asaroton tags. When the list
# of checkouts cannot be read, remove nothing.
if [[ $IMAGE == complement-asaroton:* ]] && checkouts=$(git -C "$REPO" worktree list --porcelain 2>/dev/null) \
    && [[ -n $checkouts ]]; then
    keep=$(sed -n 's/^worktree //p' <<<"$checkouts" | while IFS= read -r path; do checkout_tag "$path"; echo; done)
    docker images complement-asaroton --format '{{.Tag}}' | while IFS= read -r tag; do
        # This run's image, and this checkout's images for the other databases.
        checkout=${tag%.sqlite} checkout=${checkout%.mysql}
        [[ $tag == "${IMAGE#*:}" || $checkout == "$CHECKOUT_TAG" ]] && continue
        grep -qxF -- "$checkout" <<<"$keep" && continue
        docker rmi "complement-asaroton:$tag" >/dev/null 2>&1 || echo "complement.sh: could not remove complement-asaroton:$tag" >&2
    done || echo "complement.sh: removing images of old checkouts failed" >&2
fi
# Every build leaves the image before it untagged and adds to BuildKit's cache, which BuildKit
# did not keep down by itself: 18 GB in a day on a disk that also holds the live database
# (issue #44). Keep the most recently used 10 GB of the cache (the cargo target mount, about
# 2 GB, among them) and remove the untagged images of earlier builds.
docker builder prune -f --max-used-space 10GB >/dev/null || echo "complement.sh: pruning the build cache failed" >&2
docker image prune -f --filter "label=org.asaroton.complement=1" >/dev/null || true
cd "$COMPLEMENT_DIR"
export COMPLEMENT_BASE_IMAGE="$IMAGE"
export COMPLEMENT_SPAWN_HS_TIMEOUT_SECS=${COMPLEMENT_SPAWN_HS_TIMEOUT_SECS:-60}
export COMPLEMENT_ENABLE_DIRTY_RUNS=${COMPLEMENT_ENABLE_DIRTY_RUNS:-1}
# The homeserver containers call back to servers the tests run on this machine. With rootless
# Docker (DOCKER_HOST pointing into /run/user/...) "host.docker.internal" is not this machine;
# its loopback is reachable as 10.0.2.2 (host loopback enabled for that dockerd).
if [ -z "${COMPLEMENT_HOSTNAME_RUNNING_COMPLEMENT:-}" ] && [[ "${DOCKER_HOST:-}" == unix:///run/user/* ]]; then
    export COMPLEMENT_HOSTNAME_RUNNING_COMPLEMENT=10.0.2.2
fi
# Complement's own federation servers write their certificate to $TMPDIR/complement.crt and .key.
# In a shared /tmp another user's leftover copy makes every federation test fail with
# "permission denied", so each user gets a directory of their own.
export TMPDIR=${COMPLEMENT_TMPDIR:-${XDG_CACHE_HOME:-$HOME/.cache}/asaroton-complement/tmp}
mkdir -p "$TMPDIR"
# Each test binary runs with a directory of its own below it (scripts/complement-test-exec.sh),
# because the package binaries run side by side would otherwise overwrite each other's certificate
# and key (#434). Remove those of earlier runs: no other run is going (the lock above).
rm -rf -- "$TMPDIR"/pkg.*

# Tests that fail by decision are skipped, so that every failure of a run is a real one and a
# clean run exits 0. Each name becomes an anchored pattern, level by level for subtests;
# go test takes alternatives separated by `|`. COMPLEMENT_ALL=1 runs everything.
SKIP=()
if [ -z "${COMPLEMENT_ALL:-}" ]; then
  PATTERN=$(awk '
    match($0, /[^[:space:]]+/) {
      name = substr($0, RSTART, RLENGTH)
      if (name ~ /^#/) next
      # The file lists literal Go test names. Escape regexp punctuation before anchoring each level.
      gsub(/[][(){}.^$*+?|\\]/, "\\\\&", name)
      gsub(/\//, "$/^", name)
      print "^" name "$"
    }
  ' "$REPO/tests/complement/expected-failures.txt" | paste -sd'|')
  [ -n "$PATTERN" ] && SKIP=(-skip "$PATTERN")
fi
# go splits the -exec value into words but keeps a quoted one whole, as a checkout path may hold a space.
exec go test -count=1 -v -timeout "${COMPLEMENT_TIMEOUT:-90m}" -exec "'$REPO/scripts/complement-test-exec.sh'" "${SKIP[@]}" "${retry_package:-./tests/...}" "$@"
