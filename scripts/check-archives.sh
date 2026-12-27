#!/bin/sh
# Exactly one archive per required target in DIR, or the target already attached to the release;
# optional targets may be missing (a warning). Nothing else in DIR.
#
#   REQUIRED="..." OPTIONAL="..." ATTACHED="..." scripts/check-archives.sh DIR PREFIX
#
# PREFIX names the archives: PREFIX-<target>.tar.gz or .zip (for example snodra-catalog-v0.3.0).
# Prints built=, missing= and present= (built or attached) for "$GITHUB_OUTPUT"; exits 1 when a
# required target has no archive, a target has more than one, or DIR holds anything else.
set -eu

dir=$1 prefix=$2
REQUIRED=${REQUIRED:-} OPTIONAL=${OPTIONAL:-} ATTACHED=${ATTACHED:-}
[ -n "$REQUIRED" ] || { echo "::error::no required target list" >&2; exit 1; }
mkdir -p "$dir"

built="" missing="" present="" count=0
for target in $REQUIRED $OPTIONAL; do
  case $target in *[!a-z0-9_-]*) echo "::error::not a target name: $target" >&2; exit 1 ;; esac
  n=$(find "$dir" -maxdepth 1 -type f -name "$prefix-$target.*" | wc -l | tr -d ' ')
  if [ "$n" -eq 1 ]; then
    built="$built $target" present="$present $target" count=$((count + 1))
  elif [ "$n" -eq 0 ] && case " $ATTACHED " in *" $target "*) true ;; *) false ;; esac; then
    present="$present $target"
  elif [ "$n" -eq 0 ] && case " $OPTIONAL " in *" $target "*) true ;; *) false ;; esac; then
    missing="$missing $target"
  else
    echo "::error::$n archives for $target, not 1" >&2
    exit 1
  fi
done
total=$(find "$dir" -maxdepth 1 -type f | wc -l | tr -d ' ')
if [ "$total" -ne "$count" ]; then
  echo "::error::$total archives for $count targets" >&2
  exit 1
fi
if [ -n "$missing" ]; then
  echo "::warning::optional targets missing:$missing. Run the release workflow by hand with the tag once macOS runners are free to attach them." >&2
fi
printf 'built=%s\nmissing=%s\npresent=%s\n' "${built# }" "${missing# }" "${present# }"
