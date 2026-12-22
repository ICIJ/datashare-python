#!/bin/bash
set -e

uv run --no-sync datashare-python worker start \
    --dependencies ner.inference \
    --queue ner.gliner.gpu \
    --activity ner.extract-entities
