from hashlib import sha256
from io import BytesIO
from types import SimpleNamespace

import pytest

from shoplake.errors import ConflictError
from shoplake.v2_reports import _upload_csv


@pytest.mark.parametrize("readback", [b"day,net\n2026-09-01,150000\n", b"different"])
def test_v2_report_verifies_file_like_readback(readback):
    encoded = b"day,net\n2026-09-01,150000\n"
    stream = BytesIO(readback)

    def put_object(**options):
        assert options["Body"].read() == encoded
        assert options["IfNoneMatch"] == "*"

    store = SimpleNamespace(client=SimpleNamespace(put_object=put_object, get_object=lambda **_: {"Body": stream}))
    if readback == encoded:
        _upload_csv(store, "reports", "v2/report.csv", BytesIO(encoded), sha256(encoded).hexdigest())
    else:
        with pytest.raises(ConflictError, match="differs"):
            _upload_csv(store, "reports", "v2/report.csv", BytesIO(encoded), sha256(encoded).hexdigest())
    assert stream.closed
