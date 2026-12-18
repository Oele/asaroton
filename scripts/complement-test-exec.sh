#!/bin/sh
# go test -exec wrapper of scripts/complement.sh: runs one Complement test binary with a TMPDIR
# of its own (issue #434). Every Complement federation server writes a fresh certificate and key
# to $TMPDIR/complement.crt and complement.key and reads them back when it starts serving. With
# one TMPDIR for the package binaries that `go test ./tests/...` runs side by side, a server of
# another package could replace the pair in between; the server then never served ("tls: private
# key does not match public key") and every test that federated through it failed (2026-12-18).
# complement.sh removes these directories at the start of the next run.
dir=$(mktemp -d "${TMPDIR:-/tmp}/pkg.XXXXXX") || exit 1
TMPDIR=$dir exec "$@"
