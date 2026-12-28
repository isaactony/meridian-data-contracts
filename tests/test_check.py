"""One bad value at a time, against the real contracts."""
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from check import check, measure

CUSTOMER = {"customer_id": "C00001", "first_name": "Ruth", "last_name": "King", "email": "ruth@example.com", "phone": "07400 123456", "city": "Leeds",
            "region": "North", "segment": "Consumer", "signup_date": "2025-03-04", "marketing_opt_in": "Y"}
ORDER = {"order_id": "SO100001", "order_date": "2026-01-02", "customer_id": "C00001", "store_id": "ST001", "channel": "Store", "payment_method": "Card",
         "order_status": "Completed", "shipping_fee": "0.00"}
LINE = {"order_id": "SO100001", "line_number": "1", "product_id": "P0001", "quantity": "2", "unit_price": "10.50", "discount_pct": "0.10"}
KNOWN = {"customer_id": ["C00001"], "store_id": ["ST001", "ST016"], "order_id": ["SO100001"], "product_id": ["P0001"]}


def run(spark, contract, rows):
    df = spark.createDataFrame([[r[c] for c in rows[0]] for r in rows], ", ".join(f"{c} string" for c in rows[0]))
    references = {c: spark.createDataFrame([[k] for k in KNOWN[c]], "key string") for c in contract.references}
    return check(df.withColumn("_delivery_date", F.lit("2026-01-05").cast("date")), contract, references)


@pytest.mark.parametrize("source, base, change, rule, reason", [
    ("customers", CUSTOMER, {"customer_id": None}, "customer_id.required", "customer_id is empty"),
    ("customers", CUSTOMER, {"last_name": "  "}, "last_name.required", "last_name is empty"),
    ("customers", CUSTOMER, {"email": "ruth at example.com"}, "email.pattern", "email has the wrong form: ruth at example.com"),
    ("customers", CUSTOMER, {"segment": "Business"}, "segment.allowed", "segment is not an agreed value: Business"),
    ("customers", CUSTOMER, {"segment": "consumer"}, "segment.allowed", "segment is not an agreed value: consumer"),
    ("customers", CUSTOMER, {"signup_date": "04.03.2025"}, "signup_date.type", "signup_date can't be read as agreed: 04.03.2025"),
    ("customers", CUSTOMER, {"signup_date": "2025-02-30"}, "signup_date.type", "signup_date can't be read as agreed: 2025-02-30"),
    ("customers", CUSTOMER, {"signup_date": "2026-01-06"}, "signup_not_in_future", "not true: the signup date is not later than the delivery"),
    ("orders", ORDER, {"payment_method": "Gift Card"}, "payment_method.allowed", "payment_method is not an agreed value: Gift Card"),
    ("orders", ORDER, {"customer_id": "C99999"}, "customer_id.reference", "customer_id is not in customers: C99999"),
    ("orders", ORDER, {"store_id": "ST016"}, "online_orders_belong_to_st016", "not true: an online order has store ST016, and no other order has it"),
    ("order_lines", LINE, {"quantity": "0"}, "quantity.range", "quantity must be at least 1 and at most 500: 0"),
    ("order_lines", LINE, {"quantity": "1.5"}, "quantity.type", "quantity can't be read as agreed: 1.5"),
    ("order_lines", LINE, {"discount_pct": "10.00"}, "discount_pct.range", "discount_pct must be at least 0 and at most 0.5: 10.00"),
    ("order_lines", LINE, {"unit_price": "10.505"}, "unit_price.type", "unit_price can't be read as agreed: 10.505"),
])
def test_one_bad_value_gives_one_reason(spark, contracts, source, base, change, rule, reason):
    row = run(spark, contracts[source], [{**base, **change}]).collect()[0]
    assert [(r.rule_id, r.reason) for r in row["_reasons"]] == [(rule, reason)]


def test_a_row_gets_every_reason(spark, contracts):
    row = run(spark, contracts["order_lines"], [{**LINE, "quantity": "-1", "product_id": "P9999", "unit_price": None}]).collect()[0]
    assert {r.rule_id for r in row["_reasons"]} == {"quantity.range", "product_id.reference", "unit_price.required"}


@pytest.mark.parametrize("change, column, value", [
    ({"region": "Sth"}, "region", "South"), ({"region": "NORTH"}, "region", "North"), ({"region": "n."}, "region", "North"), ({"region": "Midlands"}, "region", "Central"),
    ({"email": "RUTH@EXAMPLE.COM"}, "email", "ruth@example.com"), ({"marketing_opt_in": "yes"}, "marketing_opt_in", "Y"), ({"marketing_opt_in": ""}, "marketing_opt_in", None),
    ({"signup_date": "04/03/2025"}, "signup_date", date(2025, 3, 4)), ({"signup_date": "04-Mar-2025"}, "signup_date", date(2025, 3, 4)),
    ({"signup_date": "2025/03/04"}, "signup_date", date(2025, 3, 4)), ({"phone": None}, "phone", None),
])
def test_agreed_spellings_are_converted(spark, contracts, change, column, value):
    row = run(spark, contracts["customers"], [{**CUSTOMER, **change}]).collect()[0]
    assert (row["_reasons"], row[column]) == ([], value)


def test_prices_lose_the_pound_sign(spark, contracts):
    row = {"product_id": "P0001", "product_name": "Kettle", "category": None, "subcategory": "Kitchen", "brand": "Apex", "unit_cost": " 500 ", "list_price": "£1,164.30", "launch_date": "2024-01-01"}
    found = run(spark, contracts["products"], [row]).collect()[0]
    assert (found["_reasons"], found["list_price"], found["unit_cost"]) == ([], Decimal("1164.30"), Decimal("500.00"))


def test_copies_count_once_and_contradictions_are_set_aside(spark, contracts):
    rows = [CUSTOMER, {**CUSTOMER, "email": "RUTH@example.com"},
            {**CUSTOMER, "customer_id": "C00002"}, {**CUSTOMER, "customer_id": "C00002", "city": "York"}]
    totals, results = measure(run(spark, contracts["customers"], rows), contracts["customers"])
    assert totals == {"rows_read": 4, "duplicates": 1, "set_aside": 2, "accepted": 1}
    assert next(r for r in results if r[0] == "key.unique")[5] == 2


def test_a_note_does_not_set_rows_aside(spark, contracts):
    rows = [CUSTOMER, {**CUSTOMER, "customer_id": "C00002", "email": None}]
    totals, results = measure(run(spark, contracts["customers"], rows), contracts["customers"])
    assert totals["accepted"] == 2
    assert next(r for r in results if r[0] == "email_mostly_filled")[4:] == (2, 1, False)
