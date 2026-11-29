#!/bin/sh
# Tests for gen-overrides.sh and the drift check of check-contract.sh: sh scripts/gen-overrides.test.sh
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0

fail() {
  echo "FAIL $*"
  failed=1
}

# A copy of the repository's contract, scripts and document.
mkdir "$work/scripts" "$work/docs"
cp -R "$root/contract" "$work/contract"
cp "$root/scripts/gen-overrides.sh" "$root/scripts/check-contract.sh" "$work/scripts/"
cp "$root/docs/contract.md" "$work/docs/"
cd "$work" || exit 1

if bash scripts/gen-overrides.sh --check >/dev/null 2>&1; then echo "ok   the checked-in files match"; else fail "the checked-in files match"; fi

# Generating again changes nothing.
before=$(cat contract/overrides/*.json | cksum)
bash scripts/gen-overrides.sh >/dev/null 2>&1
after=$(cat contract/overrides/*.json | cksum)
[ "$before" = "$after" ] && echo "ok   generation is stable" || fail "generation is stable"

# The shape of a few documents.
t=$(jq -r '.title' contract/overrides/conformance.Echo.v1.schema.json)
[ "$t" = "conformance.Echo" ] && echo "ok   a payload is titled with its type" || fail "payload title: $t"
t=$(jq -r '.title' contract/overrides/conformance.Echo.Response.v1.schema.json)
[ "$t" = "conformance.Echo.Response" ] && echo "ok   a response is titled <type>.Response" || fail "response title: $t"
t=$(jq -r '.title' contract/overrides/conformance.VersionedAnswer.v3.schema.json)
[ "$t" = "conformance.VersionedAnswer" ] && echo "ok   a named reply is titled with its own name, at its version" || fail "named reply title: $t"
[ -f contract/overrides/conformance.Versioned.v2.schema.json ] && echo "ok   a payload is at its payload version" || fail "Versioned.v2 is missing"
d=$(jq -r '."$defs" | keys | join(",")' contract/overrides/conformance.Watch.Response.v1.schema.json)
[ "$d" = "initial,update" ] && echo "ok   a subscription response holds initial and update" || fail "subscription response: $d"
if grep -q '"\$ref"' contract/overrides/*.json; then fail "a document holds a \$ref"; else echo "ok   no document holds a \$ref"; fi
[ ! -e contract/overrides/conformance.runner.Missing.v1.schema.json ] && echo "ok   a type nobody serves has no file" || fail "Missing has a file"

# A hand edit, a stale file and a stray file each fail the check, and check-contract.sh reports it.
echo '{}' >contract/overrides/conformance.Echo.v1.schema.json
if bash scripts/gen-overrides.sh --check >/dev/null 2>&1; then fail "a hand edit passes"; else echo "ok   a hand edit fails the check"; fi
if bash scripts/check-contract.sh >/dev/null 2>&1; then fail "check-contract.sh passes a hand edit"; else echo "ok   check-contract.sh fails on drift"; fi
bash scripts/gen-overrides.sh >/dev/null 2>&1
rm contract/overrides/conformance.Done.v1.schema.json
if bash scripts/gen-overrides.sh --check >/dev/null 2>&1; then fail "a missing file passes"; else echo "ok   a missing file fails the check"; fi
bash scripts/gen-overrides.sh >/dev/null 2>&1
echo '{}' >contract/overrides/conformance.Stray.v1.schema.json
if bash scripts/gen-overrides.sh --check >/dev/null 2>&1; then fail "a stray file passes"; else echo "ok   a stray file fails the check"; fi
rm contract/overrides/conformance.Stray.v1.schema.json

# A changed contract changes the documents: the check fails until they are regenerated.
jq '."$defs".payload.properties.count.type = "string"' contract/conformance.Strict.json >contract/e.tmp && mv contract/e.tmp contract/conformance.Strict.json
if bash scripts/gen-overrides.sh --check >/dev/null 2>&1; then fail "a changed contract passes"; else echo "ok   a changed contract fails until regenerated"; fi
bash scripts/gen-overrides.sh >/dev/null 2>&1
bash scripts/gen-overrides.sh --check >/dev/null 2>&1 && echo "ok   regenerated, it passes" || fail "regenerated, it passes"

# A $ref cycle, a $ref with sibling keys and a $ref to nothing fail the generation.
cp contract/conformance.Send.json contract/send.keep
jq '."$defs".error = {"$ref": "#/$defs/outcome"}' contract/send.keep >contract/conformance.Send.json
if bash scripts/gen-overrides.sh "$work/cycle" 2>"$work/err" >/dev/null; then fail "a ref cycle passes"; else grep -q "cycle" "$work/err" && echo "ok   a ref cycle fails" || fail "a ref cycle fails with another error: $(head -c 200 "$work/err")"; fi
jq '."$defs".outcome.properties.error = {"$ref": "#/$defs/error", "description": "x"}' contract/send.keep >contract/conformance.Send.json
if bash scripts/gen-overrides.sh "$work/sib" 2>"$work/err" >/dev/null; then fail "a ref with siblings passes"; else grep -q "sibling" "$work/err" && echo "ok   a ref with sibling keys fails" || fail "siblings fail with another error: $(head -c 200 "$work/err")"; fi
jq '."$defs".outcome.properties.error = {"$ref": "#/$defs/nope"}' contract/send.keep >contract/conformance.Send.json
if bash scripts/gen-overrides.sh "$work/gone" 2>"$work/err" >/dev/null; then fail "a dangling ref passes"; else grep -q "does not exist" "$work/err" && echo "ok   a ref to nothing fails" || fail "dangling ref fails with another error: $(head -c 200 "$work/err")"; fi
mv contract/send.keep contract/conformance.Send.json

exit "$failed"
