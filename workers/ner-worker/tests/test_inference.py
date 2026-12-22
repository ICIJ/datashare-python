import pytest
from ner_worker.config import GLiNERInferenceConfig
from ner_worker.constants import DEFAULT_MODEL
from ner_worker.entities import WindowText

from tests.conftest import EN_TEXT, FR_TEXT

_LABELS = ["person", "organization", "location"]


@pytest.mark.pull
@pytest.mark.parametrize("preprocessing_workers", [0, 2])
def test_gliner_runner(preprocessing_workers: int) -> None:
    from ner_worker.inference import GLiNERRunner  # noqa: PLC0415

    # Given
    config = GLiNERInferenceConfig(
        preprocessing_workers=preprocessing_workers, batch_size=2
    )
    windows = [
        WindowText(FR_TEXT, "fr"),
        WindowText("   ", "fr"),
        WindowText(EN_TEXT, "en"),
        # "du" is a stanza multi-word token: its words have no offsets
        WindowText("Le président du Sénat, Gérard Larcher, était à Lyon.", "fr"),
    ]

    # When
    with GLiNERRunner(DEFAULT_MODEL, None, config) as runner:
        spans, failures = runner.predict(windows, _LABELS, 0.5)

    # Then
    assert not failures
    found = [
        {(w.text[s.start : s.end], s.label) for s in window_spans}
        for w, window_spans in zip(windows, spans, strict=True)
    ]
    assert ("Emmanuel Macron", "person") in found[0]
    assert ("Berlin", "location") in found[0]
    assert found[1] == set()
    assert ("Paris", "location") in found[2]
    assert ("Gérard Larcher", "person") in found[3]


@pytest.mark.pull
def test_gliner_runner_should_stop_when_closed() -> None:
    from ner_worker.inference import GLiNERRunner  # noqa: PLC0415

    # Given
    config = GLiNERInferenceConfig(preprocessing_workers=2, batch_size=1)
    windows = [WindowText(FR_TEXT, "fr")] * 8

    # When
    with GLiNERRunner(DEFAULT_MODEL, None, config) as runner:
        batches = runner.predict_batches(windows, _LABELS, 0.5)
        first = next(batches)
        batches.close()
        spans, failures = runner.predict(windows[:1], _LABELS, 0.5)

    # Then
    assert first.error is None
    assert len(first.indices) == 1
    assert first.spans[0]
    assert not failures
    assert spans[0]
