"""Compatibility shim: implementation moved to 01_crawler/.

Legacy imports such as ``from crawler.paths import ...`` and tests keep
working; new code should import from ``01_crawler`` sources through this
package alias.
"""

from pathlib import Path

_IMPL = Path(__file__).resolve().parent.parent / "01_crawler"
__path__ = [str(_IMPL)]
__version__ = "2.0.0"
