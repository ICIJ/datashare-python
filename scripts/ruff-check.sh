#!/bin/bash
set -e
projects=(
    datashare-python
    workers/worker-template
    workers/asr/asr-worker
    workers/asr/caul
    workers/asr/caul-core
    workers/extract-worker
    workers/passport-worker
    workers/translation-worker
    workers/workflows-worker
)
root=$(dirname $(dirname "$(realpath $0)"))
for p in ${projects[@]}; do
    echo "Formatting $p..."
    cd "$p"
    uv run ruff check --fix .
    cd "$root"
done
