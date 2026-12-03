"""Validate a whole input set before writing, with one batch in memory.

Private temporary files retain the exact validated bytes. Reopening the source
in a second pass would allow a producer to change it after preflight. Temporary
disk use is proportional to the input set; memory use follows the largest batch.
"""

from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from shoplake.contracts import validate_batch_bytes


@contextmanager
def staged_batches(locations, loader):
    with TemporaryDirectory(prefix="shoplake-input-") as directory:
        root = Path(directory)
        sources = []
        for index, location in enumerate(locations):
            batch = loader(location)
            (root / f"{index}.jsonl").write_bytes(batch.data_bytes)
            (root / f"{index}.json").write_bytes(batch.manifest_bytes)
            sources.append(batch.source_uri)
            del batch

        def batches():
            for index, source_uri in enumerate(sources):
                yield validate_batch_bytes(
                    (root / f"{index}.json").read_bytes(),
                    (root / f"{index}.jsonl").read_bytes(), source_uri,
                )

        yield batches()
