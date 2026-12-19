"""Compatibility shim: implementation moved to layer1_ingestion/crawler.

Legacy imports such as ``from crawler.paths import ...`` and tests keep
working; new code should import from ``layer1_ingestion.crawler``.
"""

from pathlib import Path

_IMPL = Path(__file__).resolve().parent.parent / "layer1_ingestion" / "crawler"
__path__ = [str(_IMPL)]
__version__ = "2.0.0"
