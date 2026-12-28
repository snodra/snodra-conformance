#!/usr/bin/env bash
# The kafka-compat result line of one stores-profile run, from its log (run.sh's output):
#   kafka-compat <flavour> <image>: <passed>/<total> passed
#   kafka-compat <flavour> <image>: failed: <names>
# <passed> counts the `ok` lines (the broker check's and the driver's). The driver's line count
# varies with the level and the run, so <total> equals <passed> on a passing run: completeness is
# proved by the driver's summary line, which it prints only when every required scenario ran. The
# run fails when the broker never started as the flavour's image, when the broker check did not
# pass all three of its checks, when that summary line (`stores: level … scenarios passed`) is
# missing, or when nothing passed. Exit 0 only on a passing run. Reads SNODRA_KAFKA_TEST_FLAVOUR / SNODRA_KAFKA_TEST_IMAGE
# like run.sh does.
set -euo pipefail

log="${1:?usage: kafka-compat-result.sh <log>}"
here="$(cd "$(dirname "$0")" && pwd)"
want="$(sh "$here/kafka-flavour.sh")"
flavour="$(sed -n 's/^flavour=//p' <<<"$want")"
image="$(sed -n 's/^image=//p' <<<"$want")"

failures=()
passed=0
if [[ -f "$log" ]]; then
  passed="$(grep -c '^ok   ' "$log" || true)"
  started="$(sed -n 's/^interop: kafka broker //p' "$log" | tail -1)"
  if [[ "$started" != "$flavour $image" ]]; then
    failures+=("the broker never started as $flavour $image${started:+ (started: $started)}")
  fi
  checks="$(grep -c '^ok   broker: ' "$log" || true)"
  if ((checks != 3)); then
    failures+=("the broker check passed $checks of 3")
  fi
  while IFS= read -r line; do
    failures+=("$line")
  done < <(grep -E '^(kafka-check|interop): FAILED: ' "$log" || true)
  if ! grep -qE '^stores: level [0-9]+, .* scenarios passed ' "$log"; then
    failures+=("no stores summary line: a scenario failed or did not run")
  fi
else
  failures+=("no log at $log")
fi
if ((passed == 0)); then
  failures+=("zero checks passed")
fi

if ((${#failures[@]} == 0)); then
  echo "kafka-compat $flavour $image: $passed/$passed passed"
else
  names="$(printf '%s; ' "${failures[@]}")"
  echo "kafka-compat $flavour $image: failed: ${names%; }"
  exit 1
fi
