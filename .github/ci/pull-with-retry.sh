#!/usr/bin/env bash
# Pull an exact image reference, retrying only transient registry visibility/network errors.
# Usage: bash .github/ci/pull-with-retry.sh IMAGE_REF
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "usage: pull-with-retry.sh IMAGE_REF" >&2
  exit 2
fi
IMAGE_REF=$1
ATTEMPTS="${PULL_ATTEMPTS:-12}"
DELAY_SECONDS="${PULL_DELAY_SECONDS:-5}"
[[ "$ATTEMPTS" =~ ^[1-9][0-9]*$ ]] || { echo "PULL_ATTEMPTS must be a positive integer" >&2; exit 2; }
[[ "$DELAY_SECONDS" =~ ^[0-9]+$ ]] || { echo "PULL_DELAY_SECONDS must be a non-negative integer" >&2; exit 2; }

LOG="$(mktemp)"
chmod 600 "$LOG"
trap 'rm -f "$LOG"' EXIT

for ((attempt=1; attempt<=ATTEMPTS; attempt++)); do
  if docker pull "$IMAGE_REF" >"$LOG" 2>&1; then
    cat "$LOG"
    printf 'image readable after attempt %d/%d: %s\n' "$attempt" "$ATTEMPTS" "$IMAGE_REF"
    exit 0
  fi
  cat "$LOG" >&2
  # Classify permanent failures first, including mixed messages that also contain a
  # transient-looking phrase. Generic "not found" is deliberately not a transient signature.
  if grep -Eqi 'unauthorized|authentication|authorization|permission denied|access denied|denied|forbidden|credential|login|command not found|executable file not found|no such file or directory|unknown flag|invalid (username|password|argument|flag)' "$LOG"; then
    printf 'permanent docker pull failure; not retrying: %s\n' "$IMAGE_REF" >&2
    exit 1
  fi
  # Only specific registry/network signatures are retried. The final attempt still fails
  # closed; a retry must never turn a real pull error into a green CI.
  if ! grep -Eqi 'manifest unknown|manifest not found|toomanyrequests|too many requests|no such host|network is unreachable|connection reset|connection refused|temporary failure|timed out|i/o timeout|timeout|service unavailable|bad gateway|gateway timeout|(^|[^A-Za-z])EOF([^A-Za-z]|$)' "$LOG"; then
    printf 'non-transient docker pull failure; not retrying: %s\n' "$IMAGE_REF" >&2
    exit 1
  fi
  if ((attempt < ATTEMPTS)); then
    printf 'transient registry failure (attempt %d/%d); retrying in %ss\n' \
      "$attempt" "$ATTEMPTS" "$DELAY_SECONDS" >&2
    sleep "$DELAY_SECONDS"
  fi
done

printf 'image did not become readable after %d attempts: %s\n' "$ATTEMPTS" "$IMAGE_REF" >&2
exit 1
