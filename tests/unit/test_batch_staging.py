from pathlib import Path
import weakref

import pytest

from shoplake.batch_staging import staged_batches
from shoplake.contracts import BatchValidationError, validate_batch

ROOT = Path(__file__).resolve().parents[2]


def test_preflight_releases_previous_batches_and_preserves_original_bytes(tmp_path):
    source = tmp_path / "B01.manifest.json"
    source.write_bytes((ROOT / "fixtures/tiny/B01.manifest.json").read_bytes())
    data = tmp_path / "B01.jsonl"
    original = (ROOT / "fixtures/tiny/B01.jsonl").read_bytes()
    data.write_bytes(original)
    references = []

    def load(path):
        assert not any(reference() is not None for reference in references)
        batch = validate_batch(path)
        references.append(weakref.ref(batch))
        return batch

    with staged_batches([source] * 20, load) as batches:
        assert all(reference() is None for reference in references)
        # A producer change after preflight cannot change this run's inputs.
        data.write_bytes(b"changed after preflight")
        for batch in batches:
            assert batch.data_bytes == original
            assert batch.source_uri == data.as_uri()


def test_invalid_later_batch_yields_nothing_and_cleans_temporary_files(tmp_path, monkeypatch):
    from tempfile import TemporaryDirectory
    import shoplake.batch_staging as staging
    temporary_paths = []

    def temporary(**kwargs):
        result = TemporaryDirectory(dir=tmp_path, **kwargs)
        temporary_paths.append(Path(result.name))
        return result

    monkeypatch.setattr(staging, "TemporaryDirectory", temporary)
    paths = [ROOT / "fixtures/tiny/B01.manifest.json", tmp_path / "missing.json"]
    reached_writer = False
    with pytest.raises(BatchValidationError):
        with staged_batches(paths, validate_batch):
            reached_writer = True
    assert not reached_writer
    assert temporary_paths and all(not path.exists() for path in temporary_paths)


def test_consumer_failure_cleans_temporary_files(tmp_path, monkeypatch):
    from tempfile import TemporaryDirectory
    import shoplake.batch_staging as staging
    monkeypatch.setattr(staging, "TemporaryDirectory", lambda **kwargs: TemporaryDirectory(dir=tmp_path, **kwargs))
    with pytest.raises(RuntimeError):
        with staged_batches([ROOT / "fixtures/tiny/B01.manifest.json"], validate_batch) as batches:
            assert next(batches).manifest.row_count == 8
            raise RuntimeError("writer failed")
    assert not list(tmp_path.iterdir())
