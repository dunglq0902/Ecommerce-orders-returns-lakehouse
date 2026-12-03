"""Streamlit's real AppTest runtime; no network or unpublished SQL reads."""

from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest

from shoplake.errors import LakehouseError

APP = Path(__file__).resolve().parents[2] / "dashboard/app.py"


@pytest.fixture(autouse=True)
def clear_reader_cache():
    import streamlit as st
    st.cache_resource.clear()
    yield
    st.cache_resource.clear()


@pytest.fixture
def report_reader(monkeypatch):
    import shoplake.config
    import shoplake.object_store
    import shoplake.reports
    config = SimpleNamespace(s3_reports_bucket="reports", schema_prefix="test", warehouse_id="warehouse")
    monkeypatch.setattr(shoplake.config, "load_config", lambda **kwargs: config)
    monkeypatch.setattr(shoplake.object_store, "ObjectStore", lambda config: None)
    report = {
        "manifest": {"run_id": "verified-test"},
        "publication": {"published_at": "2026-09-10T00:00:00Z"},
        "daily": [{
            "order_created_date": "2026-09-01", "created_order_count": "3",
            "completed_order_count": "2", "cancelled_order_count": "1", "returned_order_count": "1",
            "gross_sales_vnd": "250000", "refund_amount_vnd": "100000", "net_sales_vnd": "150000",
            "cancelled_order_rate": "0.333333", "returned_order_rate": "0.500000",
        }],
        "product": [],
    }
    monkeypatch.setattr(shoplake.reports.Reports, "latest", lambda self: report)
    return shoplake.reports.Reports


def test_verified_report_metrics_and_empty_filter(report_reader):
    app = AppTest.from_file(str(APP), default_timeout=30).run()
    assert not app.exception
    assert [metric.value for metric in app.metric] == ["150.000 ₫", "3", "33.33%", "50.00%"]
    app.multiselect[0].set_value([]).run()
    assert not app.exception
    assert [metric.value for metric in app.metric] == ["0 ₫", "0", "—", "—"]


def test_missing_or_corrupt_report_stops_rendering(report_reader, monkeypatch):
    def unavailable(self):
        raise LakehouseError("Report checksum is invalid")
    monkeypatch.setattr(report_reader, "latest", unavailable)
    app = AppTest.from_file(str(APP), default_timeout=30).run()
    assert not app.exception
    assert len(app.error) == 1
    assert "checksum" in app.error[0].value
    assert len(app.metric) == 0


def test_large_product_report_pages_and_filters_without_changing_totals(report_reader, monkeypatch):
    report = report_reader.latest(None)
    report["product"] = [{"order_created_date": "2026-09-01", "product_id": f"P{i:04d}",
                          "net_sales_vnd": str(i)} for i in range(601)]
    monkeypatch.setattr(report_reader, "latest", lambda self: report)
    app = AppTest.from_file(str(APP), default_timeout=30).run()
    assert not app.exception
    assert len(app.dataframe[1].value) == 250
    app.number_input[0].set_value(3).run()
    assert len(app.dataframe[1].value) == 101
    app.selectbox[0].set_value("P0001").run()
    assert not app.exception
    assert len(app.dataframe[1].value) == 1
    assert app.metric[0].value == "150.000 ₫"
