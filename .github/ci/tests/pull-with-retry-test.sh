#!/usr/bin/env bash
# Behavioral tests for pull-with-retry.sh; all docker/sleep calls are fakes, never network.
set -euo pipefail

CI_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SCRIPT="$CI_DIR/pull-with-retry.sh"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

cat > "$TMP/docker" <<'EOF'
#!/usr/bin/env bash
set -u
printf '%s\n' "$*" >> "$CALLS"
count=0
[ ! -f "$COUNT" ] || count="$(cat "$COUNT")"
count=$((count + 1))
printf '%s\n' "$count" > "$COUNT"
# The script chmods its log before the first pull. Record the mode observed by the fake docker
# while the log still exists, using portable stat syntax; this proves 0600 during execution.
log_path=$(tail -1 "$CHMOD_PATH")
if [ -n "$log_path" ]; then
  # GNU stat uses -c for format; BSD/macOS uses -f. GNU-first also avoids BSD -f meaning --file-system on Linux.
  mode=$(stat -c '%a' "$log_path" 2>/dev/null || stat -f '%Lp' "$log_path" 2>/dev/null)
  printf '%s\n' "$mode" >> "$MODES"
fi

case "$FAKE_MODE" in
  success)
    echo 'fake pull complete'
    ;;
  transient)
    if [ "$count" -le 2 ]; then
      echo 'docker: manifest unknown' >&2
      exit 1
    fi
    echo 'fake pull complete'
    ;;
  always-transient)
    echo 'docker: manifest unknown' >&2
    exit 1
    ;;
  auth)
    echo 'unauthorized: authentication required' >&2
    exit 1
    ;;
  mixed)
    echo 'unauthorized: manifest unknown' >&2
    exit 1
    ;;
  dns)
    if [ "$count" -eq 1 ]; then
      echo 'dial tcp: lookup ghcr.io: no such host' >&2
      exit 1
    fi
    echo 'fake pull complete'
    ;;
  command-not-found)
    echo 'docker: command not found' >&2
    exit 1
    ;;
  generic)
    echo 'docker: an unclassified permanent failure' >&2
    exit 1
    ;;
  denied)
    echo 'denied: requested access to the resource is denied' >&2
    exit 1
    ;;
  notfound404)
    echo 'received unexpected HTTP status: 404 Not Found' >&2
    exit 1
    ;;
  ratelimit)
    if [ "$count" -eq 1 ]; then
      echo 'toomanyrequests: registry rate limit' >&2
      exit 1
    fi
    echo 'fake pull complete'
    ;;
  eof)
    if [ "$count" -eq 1 ]; then
      echo 'unexpected EOF' >&2
      exit 1
    fi
    echo 'fake pull complete'
    ;;
  manifest-not-found)
    if [ "$count" -eq 1 ]; then
      echo 'docker: manifest not found' >&2
      exit 1
    fi
    echo 'fake pull complete'
    ;;
  timeout)
    if [ "$count" -eq 1 ]; then
      echo 'dial tcp: i/o timeout' >&2
      exit 1
    fi
    echo 'fake pull complete'
    ;;
  connection-reset)
    if [ "$count" -eq 1 ]; then
      echo 'read: connection reset by peer' >&2
      exit 1
    fi
    echo 'fake pull complete'
    ;;
  *)
    echo "unknown FAKE_MODE: $FAKE_MODE" >&2
    exit 2
    ;;
esac
EOF

cat > "$TMP/sleep" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$SLEEPS"
EOF

cat > "$TMP/chmod" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$CHMOD_CALLS"
printf '%s\n' "$2" >> "$CHMOD_PATH"
/bin/chmod "$@"
EOF
chmod +x "$TMP/docker" "$TMP/sleep" "$TMP/chmod"

run_case() {
  local mode="$1" attempts="$2" expected_rc="$3" expected_calls="$4" expected_sleeps="$5" delay="${6:-0}" expected_text="${7:-}"
  local image='ghcr.io/example/modbus-pipelines@sha256:abc'
  : > "$TMP/calls"
  : > "$TMP/sleeps"
  : > "$TMP/modes"
  : > "$TMP/chmod-calls"
  : > "$TMP/chmod-path"
  rm -f "$TMP/count"
  set +e
  OUTPUT=$(PATH="$TMP:$PATH" CALLS="$TMP/calls" COUNT="$TMP/count" SLEEPS="$TMP/sleeps" \
    CHMOD_CALLS="$TMP/chmod-calls" CHMOD_PATH="$TMP/chmod-path" MODES="$TMP/modes" \
    FAKE_MODE="$mode" PULL_ATTEMPTS="$attempts" PULL_DELAY_SECONDS="$delay" \
    bash "$SCRIPT" "$image" 2>&1)
  RC=$?
  set -e
  [ "$RC" -eq "$expected_rc" ] || {
    echo "mode=$mode: expected rc=$expected_rc, got $RC" >&2
    echo "$OUTPUT" >&2
    exit 1
  }
  if [ -n "$expected_text" ]; then
    printf '%s\n' "$OUTPUT" | grep -Fq "$expected_text" || {
      echo "mode=$mode: output does not contain: $expected_text" >&2
      echo "$OUTPUT" >&2
      exit 1
    }
  fi
  local calls sleeps line mode_count
  calls="$(wc -l < "$TMP/calls" | tr -d ' ')"
  [ "$calls" -eq "$expected_calls" ] || {
    echo "mode=$mode: expected $expected_calls pulls, got $calls" >&2
    echo "$OUTPUT" >&2
    exit 1
  }
  while IFS= read -r line; do
    [ "$line" = "pull $image" ] || { echo "wrong docker argv: $line" >&2; exit 1; }
  done < "$TMP/calls"
  sleeps="$(wc -l < "$TMP/sleeps" | tr -d ' ')"
  [ "$sleeps" -eq "$expected_sleeps" ] || {
    echo "mode=$mode: expected $expected_sleeps sleeps, got $sleeps" >&2
    echo "$OUTPUT" >&2
    exit 1
  }
  if [ "$expected_sleeps" -gt 0 ] && [ "$delay" -gt 0 ]; then
    if grep -vx "$delay" "$TMP/sleeps" >/dev/null; then
      echo "mode=$mode: wrong sleep delay" >&2
      exit 1
    fi
  fi
  if [ "$expected_calls" -gt 0 ]; then
    mode_count="$(wc -l < "$TMP/modes" | tr -d ' ')"
    [ "$mode_count" -eq "$expected_calls" ] || {
      echo "mode=$mode: expected $expected_calls log-mode observations, got $mode_count" >&2
      exit 1
    }
    while IFS= read -r line; do
      [ "$line" = 600 ] || { echo "mode=$mode: log mode was $line, expected 600" >&2; exit 1; }
    done < "$TMP/modes"
    [ "$(wc -l < "$TMP/chmod-calls" | tr -d ' ')" -eq 1 ] || {
      echo "mode=$mode: expected exactly one chmod call" >&2
      exit 1
    }
    grep -Eq '^600 .+' "$TMP/chmod-calls" >/dev/null || {
      echo "mode=$mode: chmod did not request mode 600" >&2
      exit 1
    }
  fi
}

run_arg_validation() {
  set +e
  OUTPUT=$(bash "$SCRIPT" 2>&1)
  RC=$?
  set -e
  if [ "$RC" -ne 2 ] || ! printf '%s\n' "$OUTPUT" | grep -Fq 'usage:'; then
    echo "missing argument: expected rc=2/usage, got rc=$RC: $OUTPUT" >&2
    exit 1
  fi
  set +e
  OUTPUT=$(bash "$SCRIPT" ref1 ref2 2>&1)
  RC=$?
  set -e
  if [ "$RC" -ne 2 ] || ! printf '%s\n' "$OUTPUT" | grep -Fq 'usage:'; then
    echo "extra argument: expected rc=2/usage, got rc=$RC: $OUTPUT" >&2
    exit 1
  fi
}

run_case success 4 0 1 0 0
run_case transient 4 0 3 2 7
run_case always-transient 3 1 3 2 0
run_case auth 4 1 1 0 0
run_case mixed 4 1 1 0 0
run_case dns 4 0 2 1 0
run_case command-not-found 4 1 1 0 0
run_case generic 4 1 1 0 0 'non-transient'
run_case denied 4 1 1 0 0 'permanent'
run_case notfound404 4 1 1 0 0 'non-transient'
run_case ratelimit 4 0 2 1 3
run_case eof 4 0 2 1 3
run_case manifest-not-found 4 0 2 1 3
run_case timeout 4 0 2 1 3
run_case connection-reset 4 0 2 1 3
run_case success 0 2 0 0 0
run_case success abc 2 0 0 0 'PULL_ATTEMPTS'
run_case success 4 2 0 0 -5 'PULL_DELAY_SECONDS'
run_arg_validation

echo 'pull-with-retry tests: OK'
