# NER worker

Named entity extraction for Datashare with [GLiNER](https://github.com/urchade/GLiNER),
tuned for [GLiNER-X](https://huggingface.co/knowledgator/gliner-x-base) on GPU.

Entities are written to the project index exactly as Datashare's Java NER pipeline
writes them (`NamedEntity` as `Document` child, same id hashing, mention
normalization, and UTF-16 offsets), and the extractor name is added to a document's 
`nerTags`.

## Workflow

`ner.gliner` takes `NERArgs`:

| arg | default | |
|---|---|---|
| `project` | | index to process |
| `docs` | `null` | doc ids, an ES query clause, or `null` for all documents |
| `model` / `modelRevision` | `knowledgator/gliner-x-base` / `null` | any GLiNER checkpoint |
| `labels` | `person`, `organization`, `location` | GLiNER prompt label → Datashare category |
| `threshold` | `0.5` | |
| `extractor` | `GLINER` | written to `extractor` and `nerTags` |
| `skipProcessed` | `true` | skip docs whose `nerTags` already contain the extractor |

- `ner.create-batches` (`ner.io`): search document `content` and write batches of
   `targetCharsPerTask` characters to the workdir
- `ner.extract-entities` (`ner.gliner.gpu` or `ner.gliner.cpu`): extract and
   write `NamedEntity` to the workdir
- `ner.index-entities` (`ner.io`): replace document's entities with new results
   then mark it `DONE` and tag them

## Development

```shell
uv sync --extra cpu --extra inference
uv run pytest tests -m "not pull"   # unit + ES tests
uv run pytest tests -m pull         # downloads GLiNER-X and runs it on CPU
```
