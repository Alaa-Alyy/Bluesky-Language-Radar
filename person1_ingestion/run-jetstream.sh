#!/usr/bin/env bash
set -euo pipefail
umask 077
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ $# -lt 1 ]]; then
  echo "Usage: bash run-jetstream.sh /absolute/private/spool [websocket-url]" >&2
  exit 2
fi
exec java -cp "$here/lib/*" "$here/JetstreamSpool.java" "$@"
