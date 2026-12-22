import asyncio
import json
import re
import threading
from collections.abc import Iterator, Sequence
from pathlib import Path

import pytest
from datashare_python.objects import Document
from ner_worker.config import NERWorkerConfig
from ner_worker.entities import RawSpan, WindowText
from ner_worker.extraction import extract_entities_act
from ner_worker.inference import BatchPrediction
from ner_worker.objects import NERArgs

from tests.conftest import TEST_PROJECT, as_ner_doc

_GAZETTEER = {
    "Emmanuel Macron": "person",
    "Angela Merkel": "person",
    "Cédric O": "person",
    "Berlin": "location",
    "Paris": "location",
    "Commission européenne": "organization",
}


class _GazetteerRunner:
    """Fake runner tagging gazetteer entries, and failing on `fail_on` windows"""

    def __init__(
        self, fail_on: str | None = None, gazetteer: dict[str, str] | None = None
    ) -> None:
        self.languages = set()
        self._fail_on = fail_on
        self._gazetteer = _GAZETTEER if gazetteer is None else gazetteer

    def predict_batches(
        self,
        windows: Sequence[WindowText],
        labels: list[str],  # noqa: ARG002
        threshold: float,  # noqa: ARG002
    ) -> Iterator[BatchPrediction]:
        for i, w in enumerate(windows):
            self.languages.add(w.language)
            if self._fail_on is not None and self._fail_on in w.text:
                yield BatchPrediction([i], [[]], RuntimeError("boom"))
                continue
            spans = [
                RawSpan(m.start(), m.end(), label, 0.9)
                for mention, label in self._gazetteer.items()
                for m in re.finditer(re.escape(mention), w.text)
            ]
            yield BatchPrediction([i], [spans])


async def test_extract_entities_act(
    fr_doc: Document,
    en_doc: Document,
    test_worker_config: NERWorkerConfig,
    tmp_path: Path,
) -> None:
    # Given
    docs = [as_ner_doc(fr_doc), as_ner_doc(en_doc)]
    runner = _GazetteerRunner()
    output_path = tmp_path / "entities.jsonl"
    args = NERArgs(project=TEST_PROJECT)

    # When
    response, routes = await extract_entities_act(
        docs,
        runner,
        args=args,
        inference_config=test_worker_config.inference,
        filters=test_worker_config.filters,
        output_path=output_path,
    )

    # Then
    assert runner.languages == {"fr", "en"}
    assert routes == {"doc-fr": "doc-fr", "doc-en": "root-en"}
    assert response.processed.n_docs == 2
    assert response.successes.n_docs == 2
    assert response.errors.n_docs == 0
    entities = [json.loads(line) for line in output_path.read_text().splitlines()]
    found = {(ne["documentId"], ne["mention"], ne["category"]) for ne in entities}
    expected = {
        ("doc-fr", "Emmanuel Macron", "PERSON"),
        ("doc-fr", "Angela Merkel", "PERSON"),
        ("doc-fr", "Berlin", "LOCATION"),
        ("doc-fr", "Commission européenne", "ORGANIZATION"),
        ("doc-en", "Cédric O", "PERSON"),
        ("doc-en", "Paris", "LOCATION"),
    }
    assert found == expected
    assert response.n_entities == len(expected)
    assert response.n_mentions == len(expected)
    for ne in entities:
        content = fr_doc.content if ne["documentId"] == "doc-fr" else en_doc.content
        (offset,) = ne["offsets"]
        assert content[offset : offset + len(ne["mention"])] == ne["mention"]


async def test_extract_entities_act_should_report_failed_docs(
    fr_doc: Document,
    en_doc: Document,
    test_worker_config: NERWorkerConfig,
    tmp_path: Path,
) -> None:
    # Given
    docs = [as_ner_doc(fr_doc), as_ner_doc(en_doc)]
    runner = _GazetteerRunner(fail_on="Uber")
    output_path = tmp_path / "entities.jsonl"
    args = NERArgs(project=TEST_PROJECT)

    # When
    response, routes = await extract_entities_act(
        docs,
        runner,
        args=args,
        inference_config=test_worker_config.inference,
        filters=test_worker_config.filters,
        output_path=output_path,
    )

    # Then
    assert routes == {"doc-fr": "doc-fr"}
    assert response.successes.n_docs == 1
    assert response.errors.n_docs == 1
    assert response.errors.errors[0].doc_id == "doc-en"
    entities = [json.loads(line) for line in output_path.read_text().splitlines()]
    assert {ne["documentId"] for ne in entities} == {"doc-fr"}


async def test_extract_entities_act_should_drop_unrequested_labels(
    fr_doc: Document,
    test_worker_config: NERWorkerConfig,
    tmp_path: Path,
) -> None:
    # Given
    gazetteer = {"Emmanuel Macron": "person", "Berlin": "capital city"}
    runner = _GazetteerRunner(gazetteer=gazetteer)
    output_path = tmp_path / "entities.jsonl"
    args = NERArgs(project=TEST_PROJECT)

    # When
    response, _ = await extract_entities_act(
        [as_ner_doc(fr_doc)],
        runner,
        args=args,
        inference_config=test_worker_config.inference,
        filters=test_worker_config.filters,
        output_path=output_path,
    )

    # Then
    assert response.errors.n_docs == 0
    entities = [json.loads(line) for line in output_path.read_text().splitlines()]
    assert {(ne["mention"], ne["category"]) for ne in entities} == {
        ("Emmanuel Macron", "PERSON")
    }
    assert response.n_filtered_mentions == 1


class _BlockingRunner:
    """Fake runner whose first batch runs until released"""

    def __init__(self) -> None:
        self.in_batch = threading.Event()
        self.release = threading.Event()
        self.batch_done = threading.Event()
        self.closed = threading.Event()

    def predict_batches(
        self,
        windows: Sequence[WindowText],
        labels: list[str],  # noqa: ARG002
        threshold: float,  # noqa: ARG002
    ) -> Iterator[BatchPrediction]:
        try:
            for i, _ in enumerate(windows):
                self.in_batch.set()
                self.release.wait(5)
                self.batch_done.set()
                yield BatchPrediction([i], [[]])
        finally:
            self.closed.set()


async def test_extract_entities_act_should_stop_inference_on_cancel(
    fr_doc: Document,
    test_worker_config: NERWorkerConfig,
    tmp_path: Path,
) -> None:
    # Given
    runner = _BlockingRunner()
    output_path = tmp_path / "entities.jsonl"
    task = asyncio.create_task(
        extract_entities_act(
            [as_ner_doc(fr_doc)],
            runner,
            args=NERArgs(project=TEST_PROJECT),
            inference_config=test_worker_config.inference,
            filters=test_worker_config.filters,
            output_path=output_path,
        )
    )
    await asyncio.to_thread(runner.in_batch.wait, 5)

    # When
    task.cancel()
    await asyncio.sleep(0.1)

    # Then
    assert not task.done()
    runner.release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert runner.batch_done.is_set()
    assert runner.closed.is_set()
    assert not output_path.exists()


async def test_extract_entities_act_should_report_progress(
    fr_doc: Document,
    en_doc: Document,
    test_worker_config: NERWorkerConfig,
    tmp_path: Path,
) -> None:
    # Given
    reported = []

    async def progress(p: float, *, force: bool = False) -> None:  # noqa: ARG001
        reported.append(p)

    # When
    await extract_entities_act(
        [as_ner_doc(fr_doc), as_ner_doc(en_doc)],
        _GazetteerRunner(),
        args=NERArgs(project=TEST_PROJECT),
        inference_config=test_worker_config.inference,
        filters=test_worker_config.filters,
        output_path=tmp_path / "entities.jsonl",
        progress=progress,
    )

    # Then
    assert len(reported) == 2
    assert reported == sorted(reported)
    assert reported[-1] == pytest.approx(1.0)
