#!/bin/sh
# Tests for check-archives.sh and release-targets.sh: sh scripts/check-archives.test.sh
set -u
cd "$(dirname "$0")"
failed=0
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

required=$(sh ./release-targets.sh | sed -n 's/^required=//p')
optional=$(sh ./release-targets.sh | sed -n 's/^optional=//p')
[ -n "${required:-}" ] && [ -n "${optional:-}" ] || { echo "FAIL release-targets: no lists"; exit 1; }
P=x-v1.2.3

# check NAME WANT_EXIT WANT_LINE ATTACHED FILES...
check() {
  name=$1 want_exit=$2 want=$3 attached=$4
  shift 4
  d="$tmp/$name" && rm -rf "$d" && mkdir -p "$d"
  for f in "$@"; do : > "$d/$f"; done
  got=$(REQUIRED="$required" OPTIONAL="$optional" ATTACHED="$attached" sh ./check-archives.sh "$d" "$P" 2>&1)
  code=$?
  if [ "$code" -eq "$want_exit" ] && printf '%s\n' "$got" | grep -qxF -- "$want"; then
    echo "ok   $name"
  else
    echo "FAIL $name: exit $code (want $want_exit), want line '$want' in:"
    printf '%s\n' "$got" | sed 's/^/     /'
    failed=1
  fi
}

all_required() { for t in $required; do printf '%s-%s.tar.gz\n' "$P" "$t"; done; }
all_optional() { for t in $optional; do printf '%s-%s.tar.gz\n' "$P" "$t"; done; }

check "every target built"         0 "missing="                  "" $(all_required) $(all_optional)
check "macOS never started"        0 "missing=$optional"         "" $(all_required)
check "one macOS leg missing"      0 "missing=${optional##* }"   "" $(all_required) "$P-${optional%% *}.tar.gz"
check "the warning names them"     0 "::warning::optional targets missing: $optional. Run the release workflow by hand with the tag once macOS runners are free to attach them." "" $(all_required)
check "a required target missing"  1 "::error::0 archives for ${required%% *}, not 1" "" $(all_required | sed 1d)
check "two archives for a target"  1 "::error::2 archives for ${required%% *}, not 1" "" $(all_required) "$P-${required%% *}.zip"
check "a stray file"               1 "::error::$(( $(echo $required | wc -w) + 1 )) archives for $(echo $required | wc -w | tr -d ' ') targets" "" $(all_required) stray.txt
check "attached counts as present" 0 "present=$required $optional" "$required $optional"
check "late macOS run"             0 "built=$optional"           "$required" $(all_optional)
required="" check "empty required"  1 "::error::no required target list" ""

m=$(sh ./release-targets.sh ${optional%% *} | sed -n 's/^matrix=//p')
if printf '%s' "$m" | jq -e --arg t "${optional%% *}" 'map(.target) | index($t) | not' >/dev/null; then
  echo "ok   attached targets leave the matrix"
else
  echo "FAIL attached targets leave the matrix: $m"; failed=1
fi
if sh ./release-targets.sh | sed -n 's/^matrix=//p' | jq -e 'map(select(.optional == true) | .os) | all(. == "macos-latest")' >/dev/null; then
  echo "ok   the optional targets are the macOS ones"
else
  echo "FAIL the optional targets are the macOS ones"; failed=1
fi

exit $failed
