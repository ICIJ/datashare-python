import pytest
from datashare_python.objects import DatashareLanguage
from ner_worker.entities import (
    Mention,
    Utf16Offsets,
    clean_mention,
    keep_owned,
    mention_norm,
    named_entity_id,
    split_windows,
    to_named_entities,
)
from ner_worker.objects import MentionFilters, NERDoc

_JAVA_NE_ID = (
    "d526dd51f7482df7ddfb8dfd7282fa8762f23a134f5c61568e6533048adc4c"
    "0ab6f36d6bbf57c23b72f9adb2a5e14820"
)


@pytest.mark.parametrize(
    ("mention", "expected"),
    [
        ("  Émmanuel   MACRON ", "emmanuel macron"),
        ("Cédric O — Ça\tva  ŒUVRE ß", "cedric o -- ca va oeuvre ss"),
    ],
)
def test_mention_norm_matches_datashare(mention: str, expected: str) -> None:
    assert mention_norm(mention) == expected


def test_named_entity_id_matches_datashare() -> None:
    # When
    ne_id = named_entity_id("docABC", [12, 340], "SPACY", "emmanuel macron")

    # Then
    assert ne_id == _JAVA_NE_ID


@pytest.mark.parametrize(
    ("size", "overlap"), [(200, 0), (200, 40), (500, 100), (1500, 150)]
)
def test_split_windows_covers_text_once(size: int, overlap: int) -> None:
    # Given
    text = " ".join(f"word{i}" + ("\n" if i % 7 == 0 else "") for i in range(2000))

    # When
    windows = split_windows(text, size=size, overlap=overlap)

    # Then
    assert all(w.end - w.start <= size for w in windows)
    assert windows[0].own_start == 0
    assert windows[-1].own_end == len(text)
    for w, next_w in zip(windows, windows[1:], strict=False):
        assert w.own_end == next_w.own_start
        assert w.start <= w.own_start <= w.own_end <= w.end
        assert next_w.start <= w.end
        assert w.end - next_w.start <= overlap
        assert text[w.end].isspace()


def test_split_windows_should_skip_blank_windows() -> None:
    # Given
    text = "a" * 10 + " " * 500 + "b" * 10

    # When
    windows = split_windows(text, size=200, overlap=0)

    # Then
    assert [text[w.start : w.end].strip() for w in windows] == ["a" * 10, "b" * 10]


def test_split_windows_should_reject_large_overlap() -> None:
    with pytest.raises(ValueError, match="overlap"):
        split_windows("some text", size=100, overlap=50)


def test_keep_owned_keeps_overlap_mentions_once() -> None:
    # Given
    text = " ".join(["Paris"] * 200)
    windows = split_windows(text, size=300, overlap=60)
    mentions_by_window = [
        [
            Mention(i, i + 5, "location", 1.0)
            for i in range(w.start, w.end - 4)
            if text[i : i + 5] == "Paris"
        ]
        for w in windows
    ]

    # When
    kept = [
        m
        for w, mentions in zip(windows, mentions_by_window, strict=True)
        for m in keep_owned(w, mentions)
    ]

    # Then
    assert len(kept) == 200
    assert len({m.start for m in kept}) == 200


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("« Emmanuel Macron », ", "Emmanuel Macron"),
        (" (Paris).", "Paris"),
        ("the U.S. ", "the U.S."),
        ("x", None),
        ("a" * 61, None),
        ("Anne-Christine\nLang", None),
        ("https://email.uber.com/wf/click?upn=x", None),
        ("langannechristine@gmail.com", None),
        ("75013", None),
        ("EM", "EM"),
    ],
)
def test_clean_mention(text: str, expected: str | None) -> None:
    # When
    cleaned = clean_mention(text, 0, len(text), MentionFilters())

    # Then
    if expected is None:
        assert cleaned is None
    else:
        start, end = cleaned
        assert text[start:end] == expected


def test_utf16_offsets() -> None:
    # Given
    text = "a😀b é😀c"
    to_utf16 = Utf16Offsets(text)

    # When
    offsets = [to_utf16(i) for i in range(len(text) + 1)]

    # Then
    java_offsets = [
        len(text[:i].encode("utf-16-le")) // 2 for i in range(len(text) + 1)
    ]
    assert offsets == java_offsets


def test_utf16_offsets_bmp_text_is_identity() -> None:
    to_utf16 = Utf16Offsets("Émmanuel Macron à Paris")
    assert [to_utf16(i) for i in range(5)] == list(range(5))


def test_to_named_entities() -> None:
    # Given
    content = "😀 Emmanuel Macron à Paris. Macron est à Paris."
    doc = NERDoc(
        doc_id="doc-0",
        project="test-project",
        root_document="root-0",
        language=DatashareLanguage("FRENCH"),
        content=content,
    )
    macron_0 = content.index("Emmanuel Macron")
    paris_0 = content.index("Paris")
    macron_1 = content.index("Macron", paris_0)
    paris_1 = content.index("Paris", macron_1)
    mentions = [
        Mention(paris_1, paris_1 + 5, "location", 0.9),
        Mention(macron_0, macron_0 + 15, "person", 0.9),
        Mention(paris_0, paris_0 + 5, "location", 0.9),
        Mention(macron_1, macron_1 + 6, "person", 0.8),
    ]
    labels = {"person": "PERSON", "location": "LOCATION"}

    # When
    entities = to_named_entities(doc, mentions, labels=labels, extractor="GLINER")

    # Then
    by_mention = {ne["mention"]: ne for ne in entities}
    assert set(by_mention) == {"Emmanuel Macron", "Paris", "Macron"}
    paris = by_mention["Paris"]
    assert paris["offsets"] == [paris_0 + 1, paris_1 + 1]
    assert paris["category"] == "LOCATION"
    assert paris["mentionNorm"] == "paris"
    assert paris["mentionNormTextLength"] == 5
    assert paris["extractor"] == "GLINER"
    assert paris["extractorLanguage"] == "FRENCH"
    assert paris["isHidden"] is False
    assert paris["type"] == "NamedEntity"
    assert paris["join"] == {"name": "NamedEntity", "parent": "doc-0"}
    assert paris["documentId"] == "doc-0"
    assert paris["rootDocument"] == "root-0"
    assert paris["_routing"] == "root-0"
    expected_id = named_entity_id("doc-0", paris["offsets"], "GLINER", "paris")
    assert paris["_id"] == expected_id
