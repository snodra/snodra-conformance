#!/bin/bash
# The stores profile's broker check, run by run.sh (service kafka-check) before the driver, on
# either flavour: a record round-trips with its key and header through a range consumer group, and
# the broker REFUSES a commit of the group's offsets from outside the group while it has a member
# (UNKNOWN_MEMBER_ID), then accepts it once the member has left. The add-ons' reset relies on that
# refusal. rpk is only the client here (the pinned Redpanda image carries a standalone Kafka
# client); the broker is the service `kafka` of whichever flavour run.sh started. Every wait has
# its own deadline.
set -euo pipefail

topic="snodra.interop.${INTEROP_RUN:?}.check"
group="snodra.interop.${INTEROP_RUN}.check"
offsets=/tmp/offsets
rpk() { timeout 30 /usr/bin/rpk -X brokers=kafka:9092 "$@"; }
fail() {
  echo "kafka-check: FAILED: $*" >&2
  exit 1
}
describe() { rpk group describe "$group" --format json 2>&1 || true; }

rpk topic create "$topic" -p 1 -r 1 >/dev/null || fail "creating $topic"
echo value-1 | rpk topic produce "$topic" -k key-1 -H snodra-check:1 >/dev/null || fail "producing to $topic"

# The member reads the record and stays in the group (no -n: it keeps consuming until killed). Its
# 300 s bound outlasts the two 60 s waits it must stay for, with every rpk call's 30 s on top.
out=$(mktemp)
timeout 300 /usr/bin/rpk -X brokers=kafka:9092 topic consume "$topic" -g "$group" -b range \
  -f '%k|%v|%h{%k=%v}\n' >"$out" 2>&1 &
member=$!

deadline=$((SECONDS + 60))
until grep -q '^key-1|value-1|snodra-check=1$' "$out"; do
  ((SECONDS < deadline)) || fail "the record did not round-trip within 60 s: $(cat "$out")"
  kill -0 "$member" 2>/dev/null || fail "the consumer stopped: $(cat "$out")"
  sleep 0.5
done
echo "ok   broker: a record round-trips with its key and header through the group $group"

deadline=$((SECONDS + 60))
until d=$(describe) && grep -Eq '"state":[[:space:]]*"Stable"' <<<"$d" \
  && grep -Eq '"balancer":[[:space:]]*"range"' <<<"$d" && grep -Eq '"members":[[:space:]]*1[,}]' <<<"$d"; do
  ((SECONDS < deadline)) || fail "the group did not show one stable range member within 60 s: $d"
  sleep 0.5
done

# rpk maps the broker's UNKNOWN_MEMBER_ID answer to an OffsetCommit from outside a non-empty group
# to this message; any other answer, or none, is a failure.
echo "$topic 0 0" >"$offsets"
refused=$(rpk group seek "$group" --to-file "$offsets" --format json) || fail "seek while the group has a member: $refused"
grep -qF '"error":"INVALID_OPERATION: seeking a non-empty group is not allowed."' <<<"$refused" \
  || fail "the broker did not refuse an outside commit with UNKNOWN_MEMBER_ID while the group had a member: $refused"
echo "ok   broker: refuses an outside commit with UNKNOWN_MEMBER_ID while the group has a member"

kill "$member" 2>/dev/null || true
wait "$member" 2>/dev/null || true
deadline=$((SECONDS + 60))
until d=$(describe) && grep -Eq '"members":[[:space:]]*0[,}]' <<<"$d"; do
  ((SECONDS < deadline)) || fail "the group kept a member 60 s after its consumer stopped: $d"
  sleep 0.5
done
accepted=$(rpk group seek "$group" --to-file "$offsets" --format json) || fail "seek on the empty group: $accepted"
if grep -q '"error"' <<<"$accepted"; then
  fail "the broker refused an outside commit on the empty group: $accepted"
fi
echo "ok   broker: accepts the outside commit once the group is empty"
