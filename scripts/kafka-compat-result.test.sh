#!/bin/sh
# Tests for kafka-compat-result.sh: sh scripts/kafka-compat-result.test.sh
set -u
cd "$(dirname "$0")" || exit 1
failed=0
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
APACHE=apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b
REDPANDA=redpandadata/redpanda:v26.3.2@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd

# check NAME FLAVOUR WANT_EXIT WANT_LINE LOG_LINES... ("-" as the only line: no log file)
check() {
  name=$1 flavour=$2 want_exit=$3 want=$4
  shift 4
  log="$tmp/$name.log"
  if [ "$*" != - ]; then printf '%s\n' "$@" >"$log"; fi
  got=$(SNODRA_KAFKA_TEST_FLAVOUR=$flavour bash ./kafka-compat-result.sh "$log" 2>&1)
  code=$?
  if [ "$code" -eq "$want_exit" ] && [ "$got" = "$want" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name: exit $code (want $want_exit), want '$want', got '$got'"
    failed=1
  fi
}

check "a passing run" redpanda 0 "kafka-compat redpanda $REDPANDA: 5/5 passed" \
  "interop: kafka broker redpanda $REDPANDA" \
  "ok   broker: a" "ok   broker: b" "ok   broker: c" "ok   topology: x" "ok   kafka: the outbox" \
  "stores: level 4, 3 languages, 39 scenarios passed across kafka, run 1"
check "the broker never started" redpanda 1 \
  "kafka-compat redpanda $REDPANDA: failed: the broker never started as redpanda $REDPANDA; the broker check passed 0 of 3; no stores summary line: a scenario failed or did not run; zero checks passed" \
  "dependency failed to start: container kafka is unhealthy"
check "another image started" apache 1 \
  "kafka-compat apache $APACHE: failed: the broker never started as apache $APACHE (started: redpanda x/y:1)" \
  "interop: kafka broker redpanda x/y:1" \
  "ok   broker: a" "ok   broker: b" "ok   broker: c" \
  "stores: level 4, 3 languages, 39 scenarios passed across kafka, run 1"
check "the broker check failed" apache 1 \
  "kafka-compat apache $APACHE: failed: the broker check passed 1 of 3; kafka-check: FAILED: the broker accepted it; no stores summary line: a scenario failed or did not run" \
  "interop: kafka broker apache $APACHE" \
  "ok   broker: a" "kafka-check: FAILED: the broker accepted it"
check "a scenario failed" apache 1 \
  "kafka-compat apache $APACHE: failed: interop: FAILED: kafka: timed out; no stores summary line: a scenario failed or did not run" \
  "interop: kafka broker apache $APACHE" \
  "ok   broker: a" "ok   broker: b" "ok   broker: c" "interop: FAILED: kafka: timed out"
check "no log" apache 1 \
  "kafka-compat apache $APACHE: failed: no log at $tmp/no log.log; zero checks passed" -

exit $failed
