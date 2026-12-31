#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")"
kind=${1:-gset}
base=$(mktemp -d)
trap 'rm -rf -- "$base"' EXIT
for moment in before after; do
  mkdir "$base/$moment"
  code=0
  clojure -Srepro -M:probe write "$base/$moment" "$moment" "$kind" || code=$?
  if [[ $code != 17 ]]; then
    echo "Expected a halt at $moment, received $code" >&2
    exit 1
  fi
  clojure -Srepro -M:probe recover "$base/$moment" "$moment" "$kind"
done
