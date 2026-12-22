import logging
import os
import pickle
from collections import deque
from collections.abc import Iterator, Sequence
from concurrent.futures import Future, ProcessPoolExecutor
from contextlib import AbstractContextManager, closing, nullcontext
from dataclasses import dataclass
from itertools import islice
from multiprocessing import get_context
from typing import Any, Protocol

from .config import GLiNERInferenceConfig, InferenceDType
from .constants import TorchDevice
from .entities import RawSpan, WindowText

logger = logging.getLogger(__name__)

Token = tuple[str, int, int]


@dataclass(frozen=True)
class BatchPrediction:
    """Spans predicted for a batch of windows.

    `indices` are window indices, `spans` holds each window's spans aligned with
    `indices`.
    """

    indices: list[int]
    spans: list[list[RawSpan]]
    error: BaseException | None = None


class InferenceRunner(Protocol):
    def predict_batches(
        self, windows: Sequence[WindowText], labels: list[str], threshold: float
    ) -> Iterator[BatchPrediction]:
        """Lazily predict spans, one batch of windows per item"""


class StanzaTokenizer:
    def __init__(
        self,
        default_language: str,
        *,
        resources_dir: str | None = None,
        download: bool = True,
    ) -> None:
        import stanza  # noqa: PLC0415

        self._stanza = stanza
        self._default_language = default_language
        self._resources_dir = resources_dir
        self._download = download
        self._pipelines: dict[str, Any] = dict()
        if self._pipeline(default_language) is None:
            msg = (
                f"no stanza tokenizer available for default language {default_language}"
            )
            raise RuntimeError(msg)

    def _pipeline(self, language: str) -> Any:
        if language in self._pipelines:
            return self._pipelines[language]
        kwargs = {
            "lang": language,
            "processors": "tokenize",
            "use_gpu": False,
            "verbose": False,
            "download_method": None,
        }
        if self._resources_dir is not None:
            kwargs["dir"] = self._resources_dir
        pipeline = None
        try:
            pipeline = self._stanza.Pipeline(**kwargs)
        except Exception:  # noqa: BLE001
            if self._download:
                pipeline = self._download_and_load(language, kwargs)
        if pipeline is None:
            logger.warning(
                "no stanza tokenizer for %s, falling back to %s",
                language,
                self._default_language,
            )
        self._pipelines[language] = pipeline
        return pipeline

    def _download_and_load(self, language: str, kwargs: dict[str, Any]) -> Any:
        download_kwargs = {"processors": "tokenize", "verbose": False}
        if self._resources_dir is not None:
            download_kwargs["model_dir"] = self._resources_dir
        try:
            self._stanza.download(language, **download_kwargs)
            return self._stanza.Pipeline(**kwargs)
        except Exception:  # noqa: BLE001
            return None

    def tokenize(self, texts: list[str], language: str) -> list[list[Token]]:
        pipeline = self._pipeline(language) or self._pipeline(self._default_language)
        docs = [self._stanza.Document([], text=t) for t in texts]
        docs = pipeline.bulk_process(docs)
        return [
            [
                (tok.text, tok.start_char, tok.end_char)
                for sentence in doc.sentences
                for tok in sentence.tokens
                if tok.start_char is not None and tok.end_char is not None
            ]
            for doc in docs
        ]


_PREPROCESSOR: dict[str, Any] = dict()


def _init_preprocessor(
    collator_bytes: bytes,
    default_language: str,
    resources_dir: str | None,
    download: bool,  # noqa: FBT001
    n_threads: int,
) -> None:
    import torch  # noqa: PLC0415

    # several preprocessors share the CPU; avoid thread oversubscription
    torch.set_num_threads(n_threads)
    if resources_dir is not None:
        os.environ["STANZA_RESOURCES_DIR"] = resources_dir
    _PREPROCESSOR["collator"] = pickle.loads(collator_bytes)  # noqa: S301
    _PREPROCESSOR["tokenizer"] = StanzaTokenizer(
        default_language, resources_dir=resources_dir, download=download
    )


def _preprocess(windows: list[WindowText], labels: list[str]) -> dict[str, Any]:
    tokenizer: StanzaTokenizer = _PREPROCESSOR["tokenizer"]
    collator = _PREPROCESSOR["collator"]
    tokens: list[list[Token]] = [[] for _ in windows]
    by_language: dict[str, list[int]] = dict()
    for i, w in enumerate(windows):
        by_language.setdefault(w.language, []).append(i)
    for language, indices in by_language.items():
        texts = [windows[i].text for i in indices]
        for i, window_tokens in zip(
            indices, tokenizer.tokenize(texts, language), strict=True
        ):
            tokens[i] = window_tokens
    valid = [i for i, t in enumerate(tokens) if t]
    if not valid:
        return {"valid": [], "batch": None, "starts": [], "ends": []}
    input_x = [
        {"tokenized_text": [t for t, _, _ in tokens[i]], "ner": None} for i in valid
    ]
    batch = collator(input_x, entity_types=labels)
    return {
        "valid": valid,
        "batch": _to_numpy(batch),
        "starts": [[s for _, s, _ in tokens[i]] for i in valid],
        "ends": [[e for _, _, e in tokens[i]] for i in valid],
    }


_TENSOR = "__tensor__"


def _to_numpy(batch: dict[str, Any]) -> dict[str, Any]:
    import torch  # noqa: PLC0415

    return {
        k: (_TENSOR, v.numpy()) if isinstance(v, torch.Tensor) else v
        for k, v in batch.items()
    }


def _from_numpy(batch: dict[str, Any], *, pin_memory: bool) -> dict[str, Any]:
    import torch  # noqa: PLC0415

    converted = dict()
    for k, v in batch.items():
        if isinstance(v, tuple) and len(v) == 2 and v[0] == _TENSOR:  # noqa: PLR2004
            v = torch.from_numpy(v[1])  # noqa: PLW2901
            if pin_memory:
                v = v.pin_memory()  # noqa: PLW2901
        converted[k] = v
    return converted


class GLiNERRunner(AbstractContextManager):
    def __init__(
        self,
        model: str,
        model_revision: str | None,
        config: GLiNERInferenceConfig,
    ) -> None:
        import torch  # noqa: PLC0415

        if config.stanza_resources_dir is not None:
            os.environ["STANZA_RESOURCES_DIR"] = config.stanza_resources_dir
        from gliner import GLiNER  # noqa: PLC0415

        self._torch = torch
        self._config = config
        self._device = config.device.value
        self._batch_size = config.batch_size
        self._max_batch_chars = config.max_batch_chars
        self._is_cuda = config.device is TorchDevice.GPU
        if self._is_cuda:
            torch.backends.cuda.matmul.allow_tf32 = True
            torch.backends.cudnn.allow_tf32 = True
        logger.info(
            "loading %s@%s on %s...", model, model_revision or "main", self._device
        )
        self._model = GLiNER.from_pretrained(
            model, revision=model_revision, map_location=self._device
        )
        self._model.to(self._device)
        self._model.eval()
        collator_bytes = _pickle_collator(self._model.create_collator())
        init_args = (
            collator_bytes,
            config.default_language,
            config.stanza_resources_dir,
            config.download_stanza_models,
        )
        n_workers = config.preprocessing_workers
        self._pool: ProcessPoolExecutor | None = None
        if n_workers > 0:
            self._pool = ProcessPoolExecutor(
                max_workers=n_workers,
                mp_context=get_context("spawn"),
                initializer=_init_preprocessor,
                initargs=(*init_args, 1),
            )
            self._max_in_flight = n_workers * config.prefetch_factor
        else:
            _init_preprocessor(*init_args, torch.get_num_threads())
            self._max_in_flight = 1
        logger.info("model loaded, %s preprocessing workers", n_workers)

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:  # noqa: ANN001
        self.close()

    def close(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=False, cancel_futures=True)
            self._pool = None
        self._model = None
        if self._is_cuda:
            self._torch.cuda.empty_cache()

    def predict_batches(
        self, windows: Sequence[WindowText], labels: list[str], threshold: float
    ) -> Iterator[BatchPrediction]:
        results: list[list[RawSpan]] = [[] for _ in windows]
        batches = self._make_batches(windows)
        with closing(self._prepare_ahead(batches, windows, labels)) as prepared_batches:
            for indices, prepared in prepared_batches:
                try:
                    self._predict_batch(
                        indices, prepared, windows, labels, threshold, results
                    )
                except Exception as e:  # noqa: BLE001
                    logger.exception("failed to process %s windows", len(indices))
                    yield BatchPrediction(indices, [[] for _ in indices], e)
                    continue
                yield BatchPrediction(indices, [results[i] for i in indices])

    def predict(
        self, windows: Sequence[WindowText], labels: list[str], threshold: float
    ) -> tuple[list[list[RawSpan]], dict[int, BaseException]]:
        """Blocking predict of all windows, returns spans and failures by window"""
        spans: list[list[RawSpan]] = [[] for _ in windows]
        failures: dict[int, BaseException] = dict()
        for batch in self.predict_batches(windows, labels, threshold):
            for i, window_spans in zip(batch.indices, batch.spans, strict=True):
                spans[i] = window_spans
            if batch.error is not None:
                failures.update(dict.fromkeys(batch.indices, batch.error))
        return spans, failures

    def _make_batches(self, windows: Sequence[WindowText]) -> list[list[int]]:
        #  GLiNER's span layer memory grows with batch size x words x max span width so
        #  batch chars are capped
        order = sorted(range(len(windows)), key=lambda i: -len(windows[i].text))
        batches, batch, n_chars = [], [], 0
        for i in order:
            size = len(windows[i].text)
            too_many = len(batch) >= self._batch_size
            if batch and (too_many or n_chars + size > self._max_batch_chars):
                batches.append(batch)
                batch, n_chars = [], 0
            batch.append(i)
            n_chars += size
        if batch:
            batches.append(batch)
        return batches

    def _submit(
        self, windows: list[WindowText], labels: list[str]
    ) -> Future[dict[str, Any]]:
        if self._pool is not None:
            return self._pool.submit(_preprocess, windows, labels)
        future = Future()
        try:
            future.set_result(_preprocess(windows, labels))
        except Exception as e:  # noqa: BLE001
            future.set_exception(e)
        return future

    def _prepare_ahead(
        self,
        batches: list[list[int]],
        windows: Sequence[WindowText],
        labels: list[str],
    ) -> Iterator[tuple[list[int], dict[str, Any] | BaseException]]:
        pending = iter(batches)
        in_flight: deque[tuple[list[int], Future]] = deque()

        def submit(indices: list[int]) -> None:
            texts = [windows[i] for i in indices]
            in_flight.append((indices, self._submit(texts, labels)))

        try:
            for indices in islice(pending, self._max_in_flight):
                submit(indices)
            while in_flight:
                indices, future = in_flight.popleft()
                try:
                    prepared = future.result()
                except Exception as e:  # noqa: BLE001
                    prepared = e
                next_batch = next(pending, None)
                if next_batch is not None:
                    submit(next_batch)
                yield indices, prepared
        finally:
            for _, future in in_flight:
                future.cancel()

    def _predict_batch(  # noqa: PLR0917
        self,
        indices: list[int],
        prepared: dict[str, Any] | BaseException,
        windows: Sequence[WindowText],
        labels: list[str],
        threshold: float,
        results: list[list[RawSpan]],
    ) -> None:
        if isinstance(prepared, BaseException):
            raise prepared
        if not prepared["valid"]:
            return
        try:
            decoded = self._forward(prepared["batch"], threshold)
        except self._torch.cuda.OutOfMemoryError:
            if len(indices) == 1:
                raise
            self._torch.cuda.empty_cache()
            half = len(indices) // 2
            sub_chars = sum(len(windows[i].text) for i in indices[:half])
            self._max_batch_chars = max(1, min(self._max_batch_chars, sub_chars))
            logger.warning(
                "CUDA OOM, reducing batch size to %s chars", self._max_batch_chars
            )
            for sub in (indices[:half], indices[half:]):
                sub_windows = [windows[i] for i in sub]
                sub_prepared = self._submit(sub_windows, labels).result()
                self._predict_batch(
                    sub, sub_prepared, windows, labels, threshold, results
                )
            return
        starts, ends = prepared["starts"], prepared["ends"]
        for k, (j, spans) in enumerate(zip(prepared["valid"], decoded, strict=True)):
            results[indices[j]] = [
                RawSpan(
                    start=starts[k][s.start],
                    end=ends[k][s.end],
                    label=s.entity_type,
                    score=float(s.score),
                )
                for s in spans
            ]

    def _forward(self, batch: dict[str, Any], threshold: float) -> list[list[Any]]:
        torch = self._torch
        batch = _from_numpy(batch, pin_memory=self._is_cuda)
        autocast = nullcontext()
        if self._is_cuda and self._config.dtype is InferenceDType.BFLOAT16:
            autocast = torch.autocast("cuda", dtype=torch.bfloat16)
        with torch.inference_mode(), autocast:
            output = self._model.run_batch(
                batch, threshold=threshold, move_to_device=True
            )
        # bf16 probabilities are too coarse around the threshold, decode them as fp32
        logits = getattr(output, "logits", None)
        if logits is not None and logits.dtype != torch.float32:
            output.logits = logits.float()
        with torch.inference_mode():
            return self._model.decode_batch(
                output, batch, threshold=threshold, flat_ner=True, multi_label=False
            )


def _pickle_collator(collator: Any) -> bytes:
    """Pickle the collator (config + subword tokenizer) for preprocessing workers
    without GLiNER's words splitter (replaced by StanzaTokenizer)
    """
    processor = collator.data_processor
    words_splitter = getattr(processor, "words_splitter", None)
    processor.words_splitter = None
    try:
        return pickle.dumps(collator)
    finally:
        processor.words_splitter = words_splitter
