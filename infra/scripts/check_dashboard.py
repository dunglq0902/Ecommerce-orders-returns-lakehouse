"""Exercise the real Streamlit app against its configured published S3 report."""
import argparse
import json
from pathlib import Path
from time import perf_counter

from streamlit.testing.v1 import AppTest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app", type=Path, default=Path("dashboard/app.py"))
    parser.add_argument("--net-sales", type=int, required=True)
    parser.add_argument("--orders", type=int, required=True)
    parser.add_argument("--dates", type=int, required=True)
    parser.add_argument("--product-rows", type=int, required=True)
    args = parser.parse_args()
    started = perf_counter()
    money = lambda value: f"{value:,}".replace(",", ".") + " ₫"
    app = AppTest.from_file(str(args.app), default_timeout=120).run()
    assert not app.exception and not app.error
    assert app.metric[0].value == money(args.net_sales)
    assert app.metric[1].value == f"{args.orders:,}"
    daily = app.dataframe[0].value
    assert len(daily) == args.dates
    assert len(app.dataframe[1].value) == min(250, args.product_rows)
    pages = max(1, (args.product_rows + 249) // 250)
    app.number_input[0].set_value(pages).run()
    assert not app.exception and not app.error
    assert len(app.dataframe[1].value) == args.product_rows - (pages - 1) * 250
    product = app.selectbox[0].options[1]
    app.selectbox[0].set_value(product).run()
    assert not app.exception and not app.error
    assert set(app.dataframe[1].value["Mã sản phẩm"]) == {product}
    assert app.metric[0].value == money(args.net_sales)
    first = daily.iloc[0]
    app.multiselect[0].set_value([str(first["Ngày tạo đơn"])]).run()
    assert not app.exception and not app.error
    assert app.metric[0].value == money(int(first["Sau hoàn trả (VND)"]))
    assert app.metric[1].value == f"{int(first['Đơn được tạo']):,}"
    app.multiselect[0].set_value([]).run()
    assert not app.exception and not app.error
    assert [m.value for m in app.metric] == ["0 ₫", "0", "—", "—"]
    print(json.dumps({"passed": True, "orders": args.orders, "daily_rows": args.dates,
                      "product_rows": args.product_rows, "pages": pages,
                      "checks": ["totals", "last_page", "product_filter", "single_date", "empty_dates"],
                      "elapsed_seconds": round(perf_counter() - started, 3)}))


if __name__ == "__main__":
    main()
