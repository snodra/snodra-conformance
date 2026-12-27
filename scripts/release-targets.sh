#!/bin/sh
# The release targets: the only list. Prints the GitHub outputs a release needs:
#
#   scripts/release-targets.sh [ATTACHED_TARGET...] >> "$GITHUB_OUTPUT"
#
# matrix    the targets to build (JSON, for binaries.yml), without the ATTACHED ones
# required  the targets that must have an archive, separated by spaces
# optional  the targets that may be missing (macOS: GitHub's macOS runners are often unavailable)
# attached  the ATTACHED targets that are on the list
#
# Static musl and glibc builds for Linux, native builds for macOS. No Windows build: the runner
# starts each service instance in a process group of its own, which Windows does not have. `runs`: the runner can execute the binary. `optional`: the release goes on without it.
set -eu

targets='[
  {"target": "x86_64-unknown-linux-musl", "os": "ubuntu-latest", "runs": true},
  {"target": "aarch64-unknown-linux-musl", "os": "ubuntu-latest", "runs": false},
  {"target": "x86_64-unknown-linux-gnu", "os": "ubuntu-latest", "runs": true},
  {"target": "aarch64-unknown-linux-gnu", "os": "ubuntu-latest", "runs": false},
  {"target": "x86_64-apple-darwin", "os": "macos-latest", "runs": false, "optional": true},
  {"target": "aarch64-apple-darwin", "os": "macos-latest", "runs": true, "optional": true}
]'

attached=$(printf '%s\n' "$targets" | jq -r --arg a "$*" \
  '($a | split(" ")) as $s | map(select(.target as $t | $s | index($t)) | .target) | join(" ")')
printf 'matrix=%s\n' "$(printf '%s\n' "$targets" | jq -c --arg a "$attached" \
  '($a | split(" ")) as $s | map(select(.target as $t | $s | index($t) | not))')"
printf 'required=%s\n' "$(printf '%s\n' "$targets" | jq -r 'map(select(.optional != true) | .target) | join(" ")')"
printf 'optional=%s\n' "$(printf '%s\n' "$targets" | jq -r 'map(select(.optional == true) | .target) | join(" ")')"
printf 'attached=%s\n' "$attached"
