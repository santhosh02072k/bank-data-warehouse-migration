"""Build synthetic legacy data and run the 30 daily batches (+ 3 extra to catch late postings)."""
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import make_legacy
import pipeline

if __name__ == "__main__":
    root = Path(__file__).resolve().parent.parent
    legacy = str(root / "data" / "legacy.db")
    wh = str(root / "data" / "warehouse.duckdb")
    (root / "data").mkdir(exist_ok=True)
    print("legacy:", make_legacy.build(legacy))
    if Path(wh).exists():
        Path(wh).unlink()
    for s in pipeline.run_all(wh, legacy, date(2026, 1, 1), make_legacy.DAYS):
        print(s)
