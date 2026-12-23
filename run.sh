#!/bin/sh
set -eu
cmd="${1:-}"
case "$cmd" in
  build)   go build -o ./server . ;;
  migrate) exit 0 ;;
  test)    go test ./... ;;
  serve)   exec ./server ;;
  *)       echo "Usage: ./run.sh {build|migrate|test|serve}" >&2; exit 2 ;;
esac
