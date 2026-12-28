#!/bin/sh
# The Kafka broker the interop stores profile runs, from the environment:
#   SNODRA_KAFKA_TEST_FLAVOUR  apache (default) | redpanda
#   SNODRA_KAFKA_TEST_IMAGE    the broker image (default: the flavour's pinned image)
# Prints five lines: `flavour=`, `image=` (the broker), `overlay=` (the compose file run.sh adds on
# top of compose.yaml, empty for apache), `tools=` (the pinned Apache image, whose kafka-topics.sh
# kafka-init runs on either flavour) and `client=` (the pinned Redpanda image, whose rpk kafka-check
# runs on either flavour). This is the one place the Kafka images are named: the compose files take
# them from the variables run.sh exports. An unknown flavour exits 2 naming the variable and the value.
set -eu

APACHE_IMAGE=apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b
REDPANDA_IMAGE=redpandadata/redpanda:v26.3.2@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd

flavour=${SNODRA_KAFKA_TEST_FLAVOUR:-apache}
case "$flavour" in
  apache)
    image=${SNODRA_KAFKA_TEST_IMAGE:-$APACHE_IMAGE}
    overlay=
    ;;
  redpanda)
    image=${SNODRA_KAFKA_TEST_IMAGE:-$REDPANDA_IMAGE}
    overlay=compose.redpanda.yaml
    ;;
  *)
    echo "SNODRA_KAFKA_TEST_FLAVOUR=$flavour is not a Kafka test flavour: use apache or redpanda" >&2
    exit 2
    ;;
esac
echo "flavour=$flavour"
echo "image=$image"
echo "overlay=$overlay"
echo "tools=$APACHE_IMAGE"
echo "client=$REDPANDA_IMAGE"
