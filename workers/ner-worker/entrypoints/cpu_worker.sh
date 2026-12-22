#!/bin/bash
set -e

uv run --no-sync datashare-python worker start \
    --dependencies ner.inference \
    --queue ner.gliner.cpu \
    --activity ner.extract-entities
