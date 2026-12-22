"""Datashare compatibility notes (checked against datashare 21.14 Java classes):
- one NamedEntity per (mention, category) and document, with all its offsets
- offsets are Java `String` offsets, i.e. UTF-16 code units, not code points
- id = sha384_hex(f"{documentId}|{offsets}|{extractor}|{mentionNorm}")
- mentionNorm = lowercase(collapse_whitespace(trim(unidecode(mention))))
- NEs are document children routed by root document
"""

import hashlib
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Any

from unidecode import unidecode

from .constants import (
    DOC_NER_TAGS,
    DOC_STATUS,
    DOC_STATUS_DONE,
    ES_NAMED_ENTITY_TYPE,
    JOIN,
)
from .objects import MentionFilters, NERDoc

_WS = re.compile(r"\s+")
_WS_CHAR = re.compile(r"\s")
_URL_OR_EMAIL = re.compile(r"https?://|www\.|\S@\S", re.IGNORECASE)
_STRIPPED_CHARS = " \t\r\n .,;:!?'\"()[]{}<>«»“”‘’`*|"


@dataclass(frozen=True, slots=True)
class Window:
    """A slice of document text passed to the model.

    Mentions are kept only when they start in [own_start, own_end), so that mentions
    found twice in the overlap between consecutive windows are kept once.
    """

    doc_index: int
    start: int
    end: int
    own_start: int
    own_end: int


@dataclass(frozen=True, slots=True)
class Mention:
    start: int  # code point offset in the document
    end: int
    label: str
    score: float


@dataclass(frozen=True, slots=True)
class WindowText:
    """Model input: window text w/ ISO 639-1 language"""

    text: str
    language: str


@dataclass(frozen=True, slots=True)
class RawSpan:
    """Model output: a span with offsets relative to its window text"""

    start: int
    end: int
    label: str
    score: float


def split_windows(
    text: str, *, size: int, overlap: int, doc_index: int = 0
) -> list[Window]:
    """Split text into windows of at most `size` chars, cut on whitespace, with
    `overlap` chars shared between consecutive windows.
    """
    if overlap * 2 >= size:
        raise ValueError("overlap must be smaller than half the window size")
    n = len(text)
    bounds = []
    start = 0
    while start < n:
        end = min(start + size, n)
        if end < n:
            cut = max(
                text.rfind("\n", start + size // 2, end),
                text.rfind(" ", start + size // 2, end),
            )
            if cut > start:
                end = cut
        bounds.append((start, end))
        if end >= n:
            break
        next_start = end - overlap
        ws = _WS_CHAR.search(text, next_start, end)
        start = ws.end() if ws is not None else end
    windows = []
    own_start = 0
    for i, (start, end) in enumerate(bounds):
        if i + 1 < len(bounds):
            next_start = bounds[i + 1][0]
            own_end = (next_start + end) // 2 if next_start < end else end
        else:
            own_end = n
        if text[start:end].strip():
            windows.append(Window(doc_index, start, end, own_start, own_end))
        own_start = own_end
    return windows


def clean_mention(
    text: str, start: int, end: int, filters: MentionFilters
) -> tuple[int, int] | None:
    """Strip surrounding whitespace/punctuation and apply quality filters"""
    if filters.strip:
        while start < end and text[start] in _STRIPPED_CHARS:
            start += 1
        # keep a trailing "." when it closes an abbreviation like "U.S."
        while end > start and text[end - 1] in _STRIPPED_CHARS:
            if text[end - 1] == "." and end - start > 2 and text[end - 3] == ".":
                break
            end -= 1
    length = end - start
    if length < filters.min_chars or length > filters.max_chars:
        return None
    mention = text[start:end]
    if filters.drop_multiline and ("\n" in mention or "\r" in mention):
        return None
    if filters.drop_urls_and_emails and _URL_OR_EMAIL.search(mention):
        return None
    if filters.require_letter and not any(c.isalpha() for c in mention):
        return None
    return start, end


def mention_norm(mention: str) -> str:
    """Port of Datashare's org.icij.datashare.text.StringUtils.normalize"""
    return _WS.sub(" ", unidecode(mention).strip()).lower()


def named_entity_id(doc_id: str, offsets: list[int], extractor: str, norm: str) -> str:
    # Java's String.valueOf(List<Long>) formats as "[1, 2]", like Python's str(list)
    key = "|".join((doc_id, str(offsets), extractor, norm))
    return hashlib.sha384(key.encode("utf-8")).hexdigest()


class Utf16Offsets:
    """Convert Python (code point) offsets to Java (UTF-16 code unit) offsets"""

    def __init__(self, text: str) -> None:
        self._astral_before: list[int] | None = None
        if not text.isascii() and any(ord(c) > 0xFFFF for c in text):
            counts, n = [], 0
            for c in text:
                counts.append(n)
                n += ord(c) > 0xFFFF
            counts.append(n)
            self._astral_before = counts

    def __call__(self, offset: int) -> int:
        if self._astral_before is None:
            return offset
        return offset + self._astral_before[offset]


def to_named_entities(
    doc: NERDoc,
    mentions: Iterable[Mention],
    *,
    labels: dict[str, str],
    extractor: str,
) -> list[dict[str, Any]]:
    text = doc.content
    to_utf16 = Utf16Offsets(text)
    grouped: dict[tuple[str, str], list[int]] = dict()
    for m in sorted(mentions, key=lambda m: m.start):
        category = labels[m.label]
        key = (text[m.start : m.end], category)
        grouped.setdefault(key, []).append(to_utf16(m.start))
    entities = []
    language = str(doc.language)
    for (mention, category), offsets in grouped.items():
        norm = mention_norm(mention)
        source = {
            "type": ES_NAMED_ENTITY_TYPE,
            JOIN: {"name": ES_NAMED_ENTITY_TYPE, "parent": doc.id},
            "documentId": doc.id,
            "rootDocument": doc.root_document,
            "mention": mention,
            "mentionNorm": norm,
            "mentionNormTextLength": len(norm),
            "category": category,
            "offsets": offsets,
            "extractor": extractor,
            "extractorLanguage": language,
            "partsOfSpeech": None,
            "metadata": None,
            "isHidden": False,
        }
        ne_id = named_entity_id(doc.id, offsets, extractor, norm)
        entities.append({"_id": ne_id, "_routing": doc.root_document, **source})
    return entities


def keep_owned(window: Window, mentions: Iterable[Mention]) -> Iterator[Mention]:
    for m in mentions:
        if window.own_start <= m.start < window.own_end:
            yield m


def parent_update_script(extractor: str) -> dict[str, Any]:
    source = (
        f"if (ctx._source.{DOC_NER_TAGS} == null) "
        f"{{ ctx._source.{DOC_NER_TAGS} = [params.nerTag]; }} "
        f"else if (!ctx._source.{DOC_NER_TAGS}.contains(params.nerTag)) "
        f"{{ ctx._source.{DOC_NER_TAGS}.add(params.nerTag); }} "
        f"ctx._source.{DOC_STATUS} = params.status;"
    )
    return {
        "lang": "painless",
        "source": source,
        "params": {"nerTag": extractor, "status": DOC_STATUS_DONE},
    }
