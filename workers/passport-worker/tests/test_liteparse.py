from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from liteparse.types import LayoutComplexityStats, PageComplexityStats

from passport_worker.liteparse_ import (
    LiteparsePDFPreprocessor,
    LiteparsePDFPreprocessorConfig,
    may_have_passport,
)
from passport_worker.objects import ComplexityAttributes, LiteparsePageFilterStrategy
from passport_worker.preprocessing import PDFPreprocessor
from tests import TEST_RESOURCE_PATH


def test_liteparse_pdf_preprocessor_from_config() -> None:
    # Given
    config = LiteparsePDFPreprocessorConfig()
    # When
    processor = PDFPreprocessor.from_config(config)
    # Then
    assert isinstance(processor, LiteparsePDFPreprocessor)


async def test_should_skip_pages(tmp_path: Path) -> None:
    # Given
    path = TEST_RESOURCE_PATH / "liteparse_test.pdf"
    output_dir = Path(tmp_path)
    inner = AsyncMock()
    pages = [Path("some_pdf_page_as.png")]
    inner.process_pdf.return_value = pages
    config = LiteparsePDFPreprocessorConfig()
    preprocessor = LiteparsePDFPreprocessor(config, inner)

    # When
    res = await preprocessor(path, output_dir=output_dir, force_reprocessing=True)

    # Then
    assert res == pages
    expected_skip = {0}
    inner.process_pdf.assert_called_once_with(
        path, expected_skip, output_dir=output_dir, force_reprocessing=True
    )


def make_complexity(
    *, has_complex_layout: bool = False, needs_ocr: bool = False
) -> PageComplexityStats:
    return PageComplexityStats(
        page_number=0,
        text_length=2,
        text_coverage=0.5,
        has_substantial_images=True,
        image_block_count=1,
        image_coverage=0.5,
        largest_image_coverage=0.8,
        full_page_image=True,
        uncovered_vector_area=0.5,
        is_garbled=True,
        page_area=0.5,
        needs_ocr=needs_ocr,
        reasons=["scanned"],
        layout=LayoutComplexityStats(
            column_count=1,
            ruled_table_count=1,
            ruled_table_coverage=0.5,
            text_table_run_count=1,
            figure_count=1,
            figure_coverage=0.5,
            is_complex=has_complex_layout,
            reasons=["dense-graphics"],
        ),
    )


@pytest.mark.parametrize(
    ("accepted", "attributes", "expected"),
    [
        # Empty filter
        (set(), set(), False),
        (set(), {"has_complex_layout"}, False),
        (set(), {"needs_ocr"}, False),
        (set(), {"has_complex_layout", "needs_ocr"}, False),
        # Needs OCR
        ({ComplexityAttributes.NEEDS_OCR}, set(), False),
        ({ComplexityAttributes.NEEDS_OCR}, {"has_complex_layout"}, False),
        ({ComplexityAttributes.NEEDS_OCR}, {"needs_ocr"}, True),
        ({ComplexityAttributes.NEEDS_OCR}, {"has_complex_layout", "needs_ocr"}, True),
        # Has complex layout
        ({ComplexityAttributes.HAS_COMPLEX_LAYOUT}, set(), False),
        ({ComplexityAttributes.HAS_COMPLEX_LAYOUT}, {"has_complex_layout"}, True),
        ({ComplexityAttributes.HAS_COMPLEX_LAYOUT}, {"needs_ocr"}, False),
        (
            {ComplexityAttributes.HAS_COMPLEX_LAYOUT},
            {"has_complex_layout", "needs_ocr"},
            True,
        ),
        # Needs OCR + has complex layout
        (
            {ComplexityAttributes.NEEDS_OCR, ComplexityAttributes.HAS_COMPLEX_LAYOUT},
            set(),
            False,
        ),
        (
            {ComplexityAttributes.NEEDS_OCR, ComplexityAttributes.HAS_COMPLEX_LAYOUT},
            {"has_complex_layout"},
            True,
        ),
        (
            {ComplexityAttributes.NEEDS_OCR, ComplexityAttributes.HAS_COMPLEX_LAYOUT},
            {"needs_ocr"},
            True,
        ),
        (
            {ComplexityAttributes.NEEDS_OCR, ComplexityAttributes.HAS_COMPLEX_LAYOUT},
            {"has_complex_layout", "needs_ocr"},
            True,
        ),
        # Very conservative
        (LiteparsePageFilterStrategy.VERY_CONSERVATIVE, set(), False),
        (LiteparsePageFilterStrategy.VERY_CONSERVATIVE, {"has_complex_layout"}, True),
        (LiteparsePageFilterStrategy.VERY_CONSERVATIVE, {"needs_ocr"}, True),
        (
            LiteparsePageFilterStrategy.VERY_CONSERVATIVE,
            {"has_complex_layout", "needs_ocr"},
            True,
        ),
        # Very conservative
        (LiteparsePageFilterStrategy.CONSERVATIVE, set(), False),
        (LiteparsePageFilterStrategy.CONSERVATIVE, {"has_complex_layout"}, False),
        (LiteparsePageFilterStrategy.CONSERVATIVE, {"needs_ocr"}, True),
        (
            LiteparsePageFilterStrategy.CONSERVATIVE,
            {"has_complex_layout", "needs_ocr"},
            True,
        ),
        # Large scale
        (LiteparsePageFilterStrategy.LARGE_SCALE, set(), False),
        (LiteparsePageFilterStrategy.LARGE_SCALE, {"has_complex_layout"}, True),
        (LiteparsePageFilterStrategy.LARGE_SCALE, {"needs_ocr"}, False),
        (
            LiteparsePageFilterStrategy.LARGE_SCALE,
            {"has_complex_layout", "needs_ocr"},
            True,
        ),
    ],
)
async def test_may_have_passport(
    accepted: set[ComplexityAttributes] | LiteparsePageFilterStrategy,
    attributes: set[str],
    *,
    expected: bool,
) -> None:
    # Given
    complexity = make_complexity(**dict.fromkeys(attributes, True))
    if isinstance(accepted, LiteparsePageFilterStrategy):
        accepted = accepted.to_complexity_attributes()
    # When
    might_have_passport = may_have_passport(complexity, accepted)
    # Then
    assert might_have_passport is expected
