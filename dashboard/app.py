"""UI consumes only checksum-verified, published CSVs."""

import os
from decimal import Decimal

import streamlit as st

from shoplake.config import load_config
from shoplake.errors import LakehouseError
from shoplake.object_store import ObjectStore
from shoplake.reports import NULL, summarize
from shoplake.publication import read_report

st.set_page_config(page_title="ShopLake · Orders & returns", page_icon="🛍️", layout="wide")
st.title("Đơn hàng & hoàn trả")
st.caption("Báo cáo đơn hàng và hoàn trả đã được kiểm tra, công bố.")


@st.cache_resource(ttl=60, max_entries=1)
def cached_report():
    config = load_config(env_file=os.environ.get("SHOPLAKE_ENV_FILE"))
    if not config.shoplake_dataset_id or not config.shoplake_read_dsn:
        raise LakehouseError("Cần cấu hình SHOPLAKE_DATASET_ID và SHOPLAKE_READ_DSN để đọc báo cáo.")
    return read_report(config, ObjectStore(config), config.shoplake_dataset_id,
                       config.shoplake_read_dsn.get_secret_value())


if st.button("Làm mới báo cáo"):
    cached_report.clear()
    st.rerun()
try:
    report = cached_report()
except Exception as exc:
    # Driver and SDK errors can include connection details in their messages.
    message = str(exc) if isinstance(exc, LakehouseError) else "Không thể đọc báo cáo. Kiểm tra cấu hình và kết nối S3."
    st.error(message)
    st.stop()

dates = sorted({row["order_created_date"] for row in report["daily"]})
with st.expander("Lọc theo ngày tạo đơn (Asia/Bangkok)"):
    selected = st.multiselect("Ngày tạo đơn (Asia/Bangkok)", dates, default=dates)
selected = set(selected)
filtered = {**report, "daily": [row for row in report["daily"] if row["order_created_date"] in selected]}
summary = summarize(filtered)
money = lambda value: f"{value:,}".replace(",", ".") + " ₫"


def percent(value):
    return "—" if value is None else f"{Decimal(value) * 100:.2f}%"


st.metric("Doanh số sau hoàn trả", money(summary["net_sales_vnd"]))
cols = st.columns(3)
cols[0].metric("Đơn được tạo", f"{summary['created_order_count']:,}")
cols[1].metric("Tỷ lệ hủy", percent(summary["cancelled_order_rate"]))
cols[2].metric("Tỷ lệ đơn hoàn", percent(summary["returned_order_rate"]))
st.caption(
    f"Run: {report['manifest']['run_id']} · Công bố: {report['publication']['published_at']} · "
    "Hoàn đến muộn điều chỉnh ngày tạo đơn ban đầu."
)


def display_rows(rows):
    output = []
    for row in rows:
        result = {}
        for key, value in row.items():
            if key in {"pipeline_run_id", "created_at", "updated_at", "source_system", "deleted_at", "dq_score"}:
                continue
            if value == NULL:
                result[key] = None
            elif key.endswith(("_vnd", "_count", "_quantity")):
                result[key] = int(value)
            elif key.endswith("_rate"):
                result[key] = float(value)
            else:
                result[key] = value
        output.append(result)
    labels = {
        "order_created_date": "Ngày tạo đơn", "product_id": "Mã sản phẩm", "category": "Danh mục",
        "created_order_count": "Đơn được tạo", "completed_order_count": "Đơn hoàn tất",
        "cancelled_order_count": "Đơn hủy", "returned_order_count": "Đơn có hoàn trả",
        "sold_quantity": "Số lượng bán", "returned_quantity": "Số lượng hoàn",
        "gross_sales_vnd": "Doanh số (VND)", "refund_amount_vnd": "Tiền hoàn (VND)",
        "net_sales_vnd": "Sau hoàn trả (VND)", "cancelled_order_rate": "Tỷ lệ hủy",
        "returned_order_rate": "Tỷ lệ đơn hoàn",
    }
    return [{labels.get(key, key): value for key, value in row.items()} for row in output]


daily_tab, product_tab = st.tabs(["Theo ngày", "Theo sản phẩm"])
with daily_tab:
    st.dataframe(display_rows(filtered["daily"]), width="stretch", hide_index=True)
with product_tab:
    rows = [row for row in report["product"] if row["order_created_date"] in selected]
    products = sorted({row["product_id"] for row in rows})
    chosen = st.selectbox("Sản phẩm", ["Tất cả", *products])
    if chosen != "Tất cả":
        rows = [row for row in rows if row["product_id"] == chosen]
    page_size = 250
    pages = max(1, (len(rows) + page_size - 1) // page_size)
    page = st.number_input("Trang", min_value=1, max_value=pages, value=1, step=1)
    st.caption(f"{len(rows):,} dòng · Trang {page}/{pages} · Tối đa {page_size} dòng mỗi trang")
    start = (page - 1) * page_size
    st.dataframe(display_rows(rows[start:start + page_size]), width="stretch", hide_index=True)
