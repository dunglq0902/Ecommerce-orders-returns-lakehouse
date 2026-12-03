from copy import deepcopy
from decimal import Decimal, ROUND_HALF_EVEN

import pytest

from tests.scale_acceptance import assert_reports_match


EXPECTED = {
    "daily": [
        {"order_created_date": "2026-07-01", "net_sales_vnd": 123456789012,
         "created_order_count": 1112, "returned_order_rate": 1 / 3},
        {"order_created_date": "2026-07-02", "net_sales_vnd": 0,
         "created_order_count": 1111, "returned_order_rate": None},
    ],
    "product": [{"order_created_date": "2026-07-01", "product_id": "P01", "category": "A"}],
}


def csv_values():
    return {table: [{k: "\\N" if v is None else
                    str(Decimal(str(v)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN))
                    if k.endswith("_rate") else str(v) for k, v in row.items()} for row in rows]
            for table, rows in deepcopy(EXPECTED).items()}


def test_csv_nulls_large_integer_money_and_rate_rounding_are_compared():
    actual = csv_values()
    actual["daily"][0]["returned_order_rate"] = "0.333333"
    assert_reports_match(actual, EXPECTED)


@pytest.mark.parametrize("table,index,field,value", [
    ("daily", 0, "net_sales_vnd", "123456789013"),
    ("daily", 0, "net_sales_vnd", "123456789012.5"),
    ("daily", 0, "created_order_count", "1113"),
    ("daily", 0, "returned_order_rate", "0.25"),
    ("daily", 0, "returned_order_rate", "0.333334"),
    ("daily", 1, "returned_order_rate", "0"),
    ("product", 0, "category", "B"),
    ("product", 0, "order_created_date", "2026-07-02"),
])
def test_verifier_rejects_business_differences(table, index, field, value):
    actual = csv_values()
    actual[table][index][field] = value
    with pytest.raises(AssertionError):
        assert_reports_match(actual, EXPECTED)
