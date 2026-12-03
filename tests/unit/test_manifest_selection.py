from datetime import date
from pathlib import Path

from shoplake.pipeline import Pipeline


def test_discovery_reads_manifests_without_loading_unselected_data(tmp_path):
    root = Path(__file__).resolve().parents[2]
    # Payload deliberately absent: only ingest may read it after date selection.
    (tmp_path / "B01.manifest.json").write_bytes((root / "fixtures/tiny/B01.manifest.json").read_bytes())
    pipeline = object.__new__(Pipeline)
    pipeline.store = None
    assert pipeline.discover(str(tmp_path), date(2020, 1, 1), date(2020, 1, 2)) == []
    assert len(pipeline.discover(str(tmp_path))) == 1
