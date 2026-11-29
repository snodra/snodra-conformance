#!/usr/bin/env bash
# The shared schemas of the conformance types (docs/contract.md, "Shared schemas"), generated from
# contract/*.json (`$defs.payload`, and `$defs.answer`, `item` or `initial` + `update`) into
# contract/overrides/:
#
#   <type>.v<payload version>.schema.json       the payload document, titled with the type
#   <type>.Response.v1.schema.json              the response document of a reply, item or subscription
#   <reply type>.v<response version>.schema.json  the document of a reply that is a message type of its
#                                               own (x-snodra.responseType: conformance.VersionedAnswer)
#
# Each document is the envelope ($schema, title) merged with the body. Local `$ref`s are inlined, so a
# document stands alone. Keys are sorted, two-space indent, one trailing newline.
#
#   scripts/gen-overrides.sh           write contract/overrides/
#   scripts/gen-overrides.sh --check   fail when contract/overrides/ differs from what is generated
#   scripts/gen-overrides.sh DIR       write DIR instead (used by the tests)
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
src="${CONTRACT_DIR:-$root/contract}"
mode="write"
out="$src/overrides"
case "${1:-}" in
  --check) mode="check" ;;
  "") ;;
  *) out="$1" ;;
esac

target="$out"
if [ "$mode" = check ]; then target="$(mktemp -d)"; trap 'rm -rf "$target"' EXIT; fi
mkdir -p "$target"

shopt -s nullglob
files=("$src"/*.json)
[ "${#files[@]}" -gt 0 ] || { echo "gen-overrides: $src holds no schema" >&2; exit 1; }

# shellcheck disable=SC2016 # the jq program
program='
def dialect: "https://json-schema.org/draft/2020-12/schema";

# A `$ref` is `<file>.json#/$defs/<name>` or `#/$defs/<name>`; the name is taken literally (no `~0` or `~1`
# escapes: a def name here holds neither `~` nor `/`). A ref revisited on its own path is a cycle, and a `$ref`
# with sibling keys has no defined merge: both fail the generation.
def inline($files; $self; $seen):
  if type == "object" then
    if (.["$ref"]? | type) == "string" then
      if (keys | length) != 1 then error("a $ref with sibling keys: \(keys)") else . end
      | (.["$ref"] | capture("^(?<f>[^#]*)#/\\$defs/(?<n>[^/~]+)$")) as $r
      | ($r.f | if . == "" then $self else sub("\\.json$"; "") end) as $t
      | "\($t)#\($r.n)" as $key
      | if ($seen | index($key)) != null then error("a $ref cycle through \($key)") else . end
      | if $files[$t]["$defs"][$r.n] == null then error("a $ref to \($key), which does not exist") else . end
      | $files[$t]["$defs"][$r.n] | inline($files; $t; $seen + [$key])
    else map_values(inline($files; $self; $seen)) end
  elif type == "array" then map(inline($files; $self; $seen))
  else . end;

def body: if (. // {}) | keys == ["description"] then {} else (. // {}) end;

def doc($title): {"$schema": dialect, title: $title};

. as $files
| $files | to_entries[] | .value as $d
| ($d["x-snodra"]) as $x
| select($x.servedBy != "nobody")
| ($d["$id"] | sub("\\.json$"; "")) as $type
| ($d["$defs"] | inline($files; $type; [])) as $defs
| ($x.payloadVersion // 1) as $pv
| ($x.responseVersion // 1) as $rv
| ( {name: "\($type).v\($pv).schema.json", doc: (doc($type) + ($defs.payload | body))},
    ( if $defs.initial != null then
        {name: "\($type).Response.v1.schema.json",
         doc: (doc("\($type).Response") + {type: "object", "$defs": {initial: $defs.initial, update: $defs.update}})}
      elif $x.responseType != null then
        {name: "\($x.responseType).v\($rv).schema.json",
         doc: (doc($x.responseType) + (($defs.answer // $defs.item) | body))}
      else
        {name: "\($type).Response.v1.schema.json",
         doc: (doc("\($type).Response") + (($defs.answer // $defs.item) | body))}
      end ) )
'
list="$(mktemp)"
trap 'rm -f "$list"; [ "$mode" != check ] || rm -rf "$target"' EXIT
jq -n 'reduce inputs as $d ({}; .[$d["$id"] | sub("\\.json$"; "")] = $d)' "${files[@]}" >"$list"
# The program reads the object of all files; `.` is that object.
jq -c "$program" "$list" | while IFS= read -r line; do
  name="$(jq -r .name <<<"$line")"
  jq -S --indent 2 .doc <<<"$line" >"$target/$name"
done

if [ "$mode" = check ]; then
  if ! diff -r "$target" "$out" >/dev/null 2>&1; then
    echo "contract/overrides/ is out of date: run scripts/gen-overrides.sh" >&2
    diff -r "$target" "$out" | head -20 >&2 || true
    exit 1
  fi
  echo "overrides: $(find "$out" -name '*.schema.json' | wc -l | tr -d ' ') documents match contract/"
else
  echo "overrides: wrote $(find "$target" -name '*.schema.json' | wc -l | tr -d ' ') documents to $target"
fi
