#!/usr/bin/env bash
# Starts a hub and one conformance service per language, runs the interop driver, stops all.
#
#   LANGUAGES=go,rust,kotlin,python interop/run.sh
#   SNODRA_HUB_PORT=17000 interop/run.sh --profile stores
#   SNODRA_HUB_PORT=17000 LANGUAGES=go,python,typescript \
#     interop/run.sh --profile stores --stores-level 2
#
# Environment: LANGUAGES (default go,rust,kotlin,python; the stores profile runs
# go,python,typescript at every level),
# SNODRA_KAFKA_TEST_FLAVOUR (the stores profile's broker: apache, the default, or redpanda) and
# SNODRA_KAFKA_TEST_IMAGE (its image; default the flavour's pin, scripts/kafka-flavour.sh),
# SNODRA_SERVER_VERSION (hub image, default 0.8.0), SNODRA_HUB_PORT (the hub's gRPC host port,
# default 7000; use 17000 on macOS, where the AirPlay Receiver holds 7000),
# SNODRA_HUB_HTTP_PORT (the dashboard HTTP host port, default one above SNODRA_HUB_PORT),
# INTEROP_PROJECT (the compose project name; default snodra-interop-<pid>, so two runs on one host
# do not stop each other, but two runs need two SNODRA_HUB_PORT values), INTEROP_STRICT=1 (exit
# non-zero when a required exchange or scenario could not be exercised), LOCAL_SENDERS (languages
# whose service answers a unary send to a type it handles itself without the hub, comma-separated;
# default none: every official service here sends through the hub), GO_REF / GO_SRC, KOTLIN_REF /
# KOTLIN_SRC, PYTHON_REF / PYTHON_SRC and TS_REF / TS_SRC (see compose.yaml and
# compose.level2.yaml; the exchange profile builds main of each library until the next release,
# which carries the conformance service's shared schemas; a ref is a tag or a full commit SHA. The
# stores profile builds main of Go, Python and snodra-messaging-ts, whose store-interop probes
# carry the level-4 commands). The stores profile's --strict changes nothing because every scenario is required.
# It also reads INTEROP_RUN (the unique token of the run; default generated), INTEROP_PARTITIONS
# (the partitions of every topic and super stream; default one per language) and
# INTEROP_HUB_WRITE_TOKEN (the dashboard write credential the control scenarios use; default
# snodra-interop-write-token). --stores-level 2 proves the level-2 subset over go, python and
# typescript; --stores-level 3 adds the control scenarios over the same three languages, with
# TypeScript in the cross-language pairs; the default 4 proves every scenario over the same three,
# with every Go/Python pair kept and TypeScript added to the control and saga roles.
# Exit 0 only when every exchange it ran passed. The summary line names the required exchanges that
# were not exercised (those of the LOCAL_SENDERS); with INTEROP_STRICT=1 any such exchange is a failure.
set -euo pipefail

script="$(cd "$(dirname "$0")" && pwd)/$(basename "$0")"
cd "$(dirname "$0")"
profile=""
stores_level=""
while (($#)); do
  case "$1" in
    --profile)
      profile="${2:?--profile needs a value}"
      shift 2
      ;;
    --stores-level)
      stores_level="${2:?--stores-level needs a value}"
      shift 2
      ;;
    --help | -h)
      # The whole header: every comment line from line 2 to the line before `set -euo pipefail`.
      awk 'NR == 1 { next } /^set -euo pipefail$/ { exit } { sub(/^# ?/, ""); print }' "$script"
      exit 0
      ;;
    *)
      echo "run.sh: unknown argument $1" >&2
      exit 2
      ;;
  esac
done
port="${SNODRA_HUB_PORT:-7000}"
export SNODRA_HUB_PORT="$port"
http_port="${SNODRA_HUB_HTTP_PORT:-$((port + 1))}"
export SNODRA_HUB_HTTP_PORT="$http_port"
export INTEROP_HUB_WRITE_TOKEN="${INTEROP_HUB_WRITE_TOKEN:-snodra-interop-write-token}"
project="${INTEROP_PROJECT:-snodra-interop-$$}"
compose_files=()
compose_profiles=()
compose() { docker compose -p "$project" "${compose_files[@]+"${compose_files[@]}"}" "${compose_profiles[@]+"${compose_profiles[@]}"}" "$@"; }
strict=()
if [[ "${INTEROP_STRICT:-}" == "1" ]]; then strict=(--strict); fi

# The commit a library ref resolves to, for the summary: the checkout's HEAD for a *_SRC, the remote's
# commit for a tag, a branch or a full SHA (a short SHA cannot be a git build context).
resolve() {
  local name="$1" repo="$2" ref="$3" src="$4" sha
  if [[ -n "$src" ]]; then
    sha="$(git -C "$src" rev-parse HEAD 2>/dev/null || echo unknown)"
    echo "$name: $src @ $sha (local checkout)"
  elif [[ "$ref" =~ ^[0-9a-f]{40}$ ]]; then
    echo "$name: $ref"
  else
    sha="$(git ls-remote "https://github.com/snodra/$repo.git" "$ref" "$ref^{}" 2>/dev/null | tail -1 | cut -f1)"
    echo "$name: $ref @ ${sha:-unknown}"
  fi
}
print_refs() {
  echo "interop: library commits built:"
  for entry in "$@"; do
    case "$entry" in
      go) resolve go snodra-messaging-go "${GO_REF:-main}" "${GO_SRC:-}" ;;
      kotlin) resolve kotlin snodra-messaging "${KOTLIN_REF:-main}" "${KOTLIN_SRC:-}" ;;
      python) resolve python snodra-messaging-python "${PYTHON_REF:-main}" "${PYTHON_SRC:-}" ;;
      typescript) resolve typescript snodra-messaging-ts "${TS_REF:-main}" "${TS_SRC:-}" ;;
      rust) echo "rust: the reference service of this checkout ($(git rev-parse --short HEAD 2>/dev/null || echo unknown))" ;;
    esac | sed 's/^/  /'
  done
}

# shellcheck disable=SC2329 # invoked by the EXIT trap below
cleanup() {
  # `down` removes only the services of the active profiles: the stores profile's services are in
  # `profiles: [stores]`, so the profile that started them is passed again.
  compose down --volumes --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

case "$profile" in
  "" | exchange | exchanges)
    if [[ -n "$stores_level" ]]; then
      echo "run.sh: --stores-level applies to --profile stores only" >&2
      exit 2
    fi
    languages="${LANGUAGES:-go,rust,kotlin,python}"
    services="${languages//,/ }"
    local_senders=()
    if [[ -n "${LOCAL_SENDERS:-}" ]]; then local_senders=(--local-senders "$LOCAL_SENDERS"); fi
    # shellcheck disable=SC2086 # the service names are a word list
    compose up -d --build --wait hub $services
    status=0
    cargo run -q -p snodra-interop -- --hub "127.0.0.1:$port" --languages "$languages" ${local_senders[@]+"${local_senders[@]}"} ${strict[@]+"${strict[@]}"} || status=$?
    # shellcheck disable=SC2086 # the language names are a word list
    print_refs $services
    if ((status != 0)); then
      # shellcheck disable=SC2086 # the service names are a word list
      compose logs --no-color --tail 60 $services >&2 || true
    fi
    exit "$status"
    ;;
  stores)
    compose_profiles=(--profile stores)
    stores_level="${stores_level:-4}"
    if [[ "$stores_level" != 2 && "$stores_level" != 3 && "$stores_level" != 4 ]]; then
      echo "run.sh --profile stores: --stores-level must be 2, 3 or 4" >&2
      exit 2
    fi
    languages="${LANGUAGES:-go,python,typescript}"
    wanted="go,python,typescript"
    sorted="$(printf '%s\n' ${languages//,/ } | sort | paste -sd, -)"
    if [[ "$sorted" != "$wanted" ]]; then
      echo "run.sh --profile stores --stores-level ${stores_level}: LANGUAGES must be ${wanted}; the other languages' store-interop services are a follow-up" >&2
      exit 2
    fi
    # One partition per language: every language owns one and consumes what the others publish.
    # The level-2 overlay, used at every level, replaces the RabbitMQ init so it creates that many.
    partitions="${INTEROP_PARTITIONS:-$(printf '%s\n' ${languages//,/ } | wc -l | tr -d ' ')}"
    export INTEROP_PARTITIONS="$partitions"
    compose_files=(-f compose.yaml -f compose.level2.yaml)
    # The Kafka broker: SNODRA_KAFKA_TEST_FLAVOUR (apache or redpanda) and SNODRA_KAFKA_TEST_IMAGE.
    kafka_flavour="$(sh ../scripts/kafka-flavour.sh)"
    kafka_image="$(sed -n 's/^image=//p' <<<"$kafka_flavour")"
    kafka_overlay="$(sed -n 's/^overlay=//p' <<<"$kafka_flavour")"
    INTEROP_KAFKA_TOOLS_IMAGE="$(sed -n 's/^tools=//p' <<<"$kafka_flavour")"
    INTEROP_KAFKA_CLIENT_IMAGE="$(sed -n 's/^client=//p' <<<"$kafka_flavour")"
    kafka_flavour="$(sed -n 's/^flavour=//p' <<<"$kafka_flavour")"
    export INTEROP_KAFKA_IMAGE="$kafka_image" INTEROP_KAFKA_TOOLS_IMAGE INTEROP_KAFKA_CLIENT_IMAGE
    if [[ -n "$kafka_overlay" ]]; then compose_files+=(-f "$kafka_overlay"); fi
    services="store-go store-python store-typescript"
    run="${INTEROP_RUN:-$(date +%s)$$}"
    export INTEROP_RUN="$run"
    # shellcheck disable=SC2086 # the service names are a word list
    compose up -d --build --wait hub $services
    echo "interop: kafka broker $kafka_flavour $(docker inspect --format '{{.Config.Image}}' "$(compose ps -q kafka)")"
    status=0
    compose run --rm --no-deps kafka-check || status=$?
    if ((status == 0)); then
      # shellcheck disable=SC2086 # the service names are a word list
      cargo run -q -p snodra-interop -- stores --hub "127.0.0.1:$port" --hub-api "127.0.0.1:$http_port" --languages "$languages" --run "$run" --stores-level "$stores_level" ${strict[@]+"${strict[@]}"} || status=$?
    fi
    # The languages, not the compose services: the summary names each library's commit.
    print_refs go python typescript
    if ((status != 0)); then
      # shellcheck disable=SC2086 # the service names are a word list
      compose logs --no-color --tail 100 $services kafka kafka-init rabbitmq rabbitmq-init postgres mysql mongo mongo-init >&2 || true
    fi
    exit "$status"
    ;;
  *)
    echo "run.sh: unknown profile ${profile} (the profiles are exchange and stores)" >&2
    exit 2
    ;;
esac
