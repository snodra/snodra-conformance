#!/bin/sh
# Tests for kafka-flavour.sh: sh scripts/kafka-flavour.test.sh
set -u
cd "$(dirname "$0")" || exit 1
failed=0
APACHE=apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b
REDPANDA=redpandadata/redpanda:v26.3.2@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd

# check NAME FLAVOUR IMAGE WANT (FLAVOUR or IMAGE "-" leaves the variable unset)
check() {
  name=$1 flavour=$2 image=$3 want=$4
  got=$(
    unset SNODRA_KAFKA_TEST_FLAVOUR SNODRA_KAFKA_TEST_IMAGE
    [ "$flavour" = - ] || export SNODRA_KAFKA_TEST_FLAVOUR="$flavour"
    [ "$image" = - ] || export SNODRA_KAFKA_TEST_IMAGE="$image"
    out=$(sh ./kafka-flavour.sh 2>&1) || { echo "exit $?: $out"; exit 0; }
    printf '%s\n' "$out" | paste -sd' ' -
  )
  if [ "$got" = "$want" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name: want '$want', got '$got'"
    failed=1
  fi
}

check "apache by default"         -        -          "flavour=apache image=$APACHE overlay= tools=$APACHE client=$REDPANDA"
check "apache by name"            apache   -          "flavour=apache image=$APACHE overlay= tools=$APACHE client=$REDPANDA"
check "redpanda by name"          redpanda -          "flavour=redpanda image=$REDPANDA overlay=compose.redpanda.yaml tools=$APACHE client=$REDPANDA"
check "the image overrides apache"   apache   my/kafka:1 "flavour=apache image=my/kafka:1 overlay= tools=$APACHE client=$REDPANDA"
check "the image overrides redpanda" redpanda my/rp:1    "flavour=redpanda image=my/rp:1 overlay=compose.redpanda.yaml tools=$APACHE client=$REDPANDA"
check "an unknown flavour fails"  confluent -         "exit 2: SNODRA_KAFKA_TEST_FLAVOUR=confluent is not a Kafka test flavour: use apache or redpanda"

# The compose files name no Kafka image: they take them from the variables run.sh exports from
# this helper, so a pin bumped here is the pin every service runs.
pins=$(grep -nE 'apache/kafka[:@]|redpandadata/redpanda[:@]' ../interop/*.yaml)
if [ -z "$pins" ]; then
  echo "ok   the compose files name no Kafka image"
else
  echo "FAIL the compose files name a Kafka image (use the variables run.sh exports): $pins"
  failed=1
fi

exit $failed
