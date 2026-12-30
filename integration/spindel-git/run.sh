#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")"
base=$(mktemp -d)
trap 'rm -rf -- "$base"' EXIT
export GIT_CONFIG_GLOBAL=/dev/null
export GIT_AUTHOR_NAME=Fixture GIT_AUTHOR_EMAIL=fixture@example.invalid
export GIT_COMMITTER_NAME=Fixture GIT_COMMITTER_EMAIL=fixture@example.invalid
for moment in before after; do
  mkdir "$base/$moment"
  code=0
  clojure -Srepro -M:probe write "$base/$moment" "$moment" || code=$?
  if [[ $code != 17 ]]; then
    echo "Expected a halt at $moment, received $code" >&2
    exit 1
  fi
  clojure -Srepro -M:probe recover "$base/$moment" "$moment"
done
