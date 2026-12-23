import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import make_legacy  # noqa: E402
import pipeline  # noqa: E402


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    d = tmp_path_factory.mktemp("bank")
    legacy, wh = str(d / "legacy.db"), str(d / "wh.duckdb")
    stats = make_legacy.build(legacy)
    results = pipeline.run_all(wh, legacy, date(2026, 1, 1), make_legacy.DAYS)
    return dict(legacy=legacy, wh=wh, stats=stats, results=results)
