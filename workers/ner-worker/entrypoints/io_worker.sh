#!/bin/bash
set -e

uv run --no-sync datashare-python worker start \
    --dependencies ner.io \
    --queue ner.io \
    --activity ner.worker-config \
    --activity ner.create-batches \
    --activity ner.index-entities
