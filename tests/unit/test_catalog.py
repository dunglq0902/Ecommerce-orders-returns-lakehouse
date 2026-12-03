from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from shoplake.bronze import Bronze, catalog_for
from shoplake.errors import ConflictError


def test_catalog_uses_name_and_verifies_server_uuid(monkeypatch):
    from pydantic import SecretStr
    config = SimpleNamespace(
        catalog_uri="http://localhost:8181/catalog", catalog_warehouse="shoplake",
        warehouse_id="warehouse-uuid", s3_endpoint_url="http://localhost:8333",
        s3_access_key_id=SecretStr("test"), s3_secret_access_key=SecretStr("test"),
        s3_region="us-east-1", catalog_token=None, catalog_credential=None,
    )
    loader = Mock(return_value=SimpleNamespace(properties={"prefix": "warehouse-uuid"}))
    monkeypatch.setattr("shoplake.bronze.load_catalog", loader)
    catalog_for(config)
    assert loader.call_args.kwargs["warehouse"] == "shoplake"
    loader.return_value.properties["prefix"] = "different-warehouse"
    with pytest.raises(ConflictError):
        catalog_for(config)


def test_static_s3_io_overrides_remote_signing_fsspec(monkeypatch):
    from pydantic import SecretStr
    bronze = object.__new__(Bronze)
    bronze.config = SimpleNamespace(
        s3_endpoint_url="http://127.0.0.1:8333", s3_access_key_id=SecretStr("test"),
        s3_secret_access_key=SecretStr("test"), s3_region="us-east-1",
    )
    table = SimpleNamespace(io=SimpleNamespace(properties={
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO", "s3.endpoint": "http://internal:8333",
    }))
    bronze.client_io(table)
    assert type(table.io).__name__ == "PyArrowFileIO"
    assert table.io.properties["s3.endpoint"] == "http://127.0.0.1:8333"


def test_bronze_metadata_is_reused_only_within_one_ingestion_instance():
    bronze = object.__new__(Bronze)
    bronze.catalog = Mock()
    bronze.identifier = ("test_bronze", "events")
    bronze.client_io = lambda table: table
    first = bronze.table()
    assert bronze.table() is first
    bronze.catalog.load_table.assert_called_once_with(bronze.identifier)
