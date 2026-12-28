"""Small deliveries through the whole path: checked, set aside, held, released and replaced."""
import pytest

from contract import Contract
from deliveries import Store, units

HEAD = {
    "stores": "store_id,store_name,channel,city,region,open_date,floor_area_sqm",
    "products": "product_id,product_name,category,subcategory,brand,unit_cost,list_price,launch_date",
    "customers": "customer_id,first_name,last_name,email,phone,city,region,segment,signup_date,marketing_opt_in",
    "orders": "order_id,order_date,customer_id,store_id,channel,payment_method,order_status,shipping_fee",
    "order_lines": "order_id,line_number,product_id,quantity,unit_price,discount_pct",
}


def customer(n, city="Leeds"):
    return f"C{n:05},Ruth,King,r{n}@example.com,07400 123456,{city},North,Consumer,2025-03-04,Y"


def order(n, who=1, pay="Card", day="2026-01-02"):
    return f"SO{n:06},{day},C{who:05},ST001,Store,{pay},Completed,0.00"


def line(n, quantity=1, discount="0.10"):
    return f"SO{n:06},1,P0001,{quantity},10.00,{discount}"


class Shop:
    def __init__(self, spark, folder, contracts):
        self.spark, self.folder, self.contracts, self.paths = spark, folder, contracts, []
        self.store = Store(spark, str(folder / "tables"), contracts)
        self.put("2026-01-01", "stores", ["ST001,Leeds,Store,Leeds,North,2015-04-13,1576"])
        self.put("2026-01-01", "products", ["P0001,Kettle,Electronics,Kitchen,Apex,5.00,10.00,2024-01-01"])
        self.put("2026-01-01", "customers", [customer(1)])

    def put(self, day, file, rows, head=None):
        path = self.folder / "landing" / day / f"{file}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        source = next(s for s in sorted(HEAD, key=len, reverse=True) if file.startswith(s))
        path.write_text("\n".join([head or HEAD[source], *rows]) + "\n", encoding="utf-8")
        self.paths.append(str(path))

    def run(self):
        return {x["unit"]: x for x in self.store.run(self.paths)}

    def keys(self, source, column):
        return sorted(str(r[0]) for r in self.store.table(source).select(column).collect())

    def waiting(self):
        return sorted((r["source"], r["row_key"], r["status"]) for r in self.store.table("quarantine").collect())


@pytest.fixture
def shop(spark, tmp_path, contracts):
    return Shop(spark, tmp_path, contracts)


def test_file_names_say_what_a_file_holds():
    found = units(["x/2025-12-31/orders_2024.csv", "x/2025-12-31/orders_2025.csv", "x/2026-01-13/order_lines_2026-01-12.csv", "x/2026-01-13/prices.csv"], ["orders", "order_lines"])
    assert [(u.name, u.source, u.delivery_date, len(u.paths)) for u in found] == [
        ("2025-12-31/orders", "orders", "2025-12-31", 2), ("2026-01-13/order_lines/2026-01-12", "order_lines", "2026-01-12", 1)]


def test_an_order_waits_for_its_customer_and_takes_its_lines_along(shop):
    shop.put("2026-01-02", "orders", [order(1), order(2, who=2)])
    shop.put("2026-01-02", "order_lines", [line(1), line(2)])
    shop.run()
    assert shop.keys("orders", "order_id") == shop.keys("order_lines", "order_id") == ["SO000001"]
    assert shop.waiting() == [("order_lines", "SO000002|1", "Open"), ("orders", "SO000002", "Open")]
    shop.put("2026-01-03", "customers_2026-01-02", [customer(2)])
    shop.run()
    assert shop.keys("orders", "order_id") == shop.keys("order_lines", "order_id") == ["SO000001", "SO000002"]
    assert {s for _, _, s in shop.waiting()} == {"Released"}
    assert shop.run() == {}


def test_a_corrected_row_replaces_the_waiting_one(shop):
    shop.put("2026-01-02", "orders", [order(1, day="02.01.2026")])
    shop.run()
    shop.put("2026-01-03", "orders_2026-01-02", [order(1)])
    shop.run()
    assert shop.waiting() == [("orders", "SO000001", "Replaced")]
    assert shop.keys("orders", "order_date") == ["2026-01-02"]


def test_a_delivery_full_of_mistakes_is_held_until_it_is_sent_again(shop):
    numbers = range(1, 21)
    shop.put("2026-01-02", "orders", [order(n) for n in numbers])
    shop.put("2026-01-02", "order_lines", [line(n, discount="10.00") for n in numbers])
    held = shop.run()["2026-01-02/order_lines"]
    assert held["status"] == "Held" and held["reason"] == "100% of the rows break the contract, most often discount_pct.range"
    assert shop.keys("order_lines", "order_id") == [] and shop.waiting() == []
    shop.put("2026-01-03", "order_lines_2026-01-02", [line(n) for n in numbers])
    assert shop.run()["2026-01-03/order_lines/2026-01-02"]["accepted"] == 20
    assert shop.run() == {}


def test_a_lost_column_holds_the_orders_and_their_lines(shop):
    numbers = range(1, 21)
    shop.put("2026-01-02", "orders", [order(n) for n in numbers], head=HEAD["orders"].replace("shipping_fee", "delivery_fee"))
    shop.put("2026-01-02", "order_lines", [line(n) for n in numbers])
    found = shop.run()
    assert found["2026-01-02/orders"]["reason"] == "column missing: shipping_fee"
    assert found["2026-01-02/order_lines"]["status"] == "Held"
    shop.put("2026-01-03", "orders_2026-01-02", [order(n) for n in numbers])
    found = shop.run()
    assert found["2026-01-02/order_lines"]["status"] == "Loaded" and len(shop.keys("order_lines", "order_id")) == 20


def test_an_older_delivery_does_not_overwrite_a_newer_row(shop):
    shop.put("2026-01-05", "customers", [customer(1, "York")])
    shop.run()
    shop.put("2026-01-06", "customers_2026-01-04", [customer(1, "Bath")])
    shop.run()
    assert shop.keys("customers", "city") == ["York"]


def test_a_new_contract_releases_rows_and_adds_a_column(shop):
    shop.put("2026-01-02", "customers", [customer(2) + ",Gold"], head=HEAD["customers"] + ",favourite_store")
    shop.put("2026-01-02", "orders", [order(1, pay="Store Credit")])
    assert "column not in the contract: favourite_store" in shop.run()["2026-01-02/customers"]["notes"]
    text = shop.contracts["orders"].text.replace("          - value: Cash\n", "          - value: Cash\n          - value: Store Credit\n").replace("version: 1.", "version: 2.")
    more = shop.contracts["customers"].text.replace("      - name: marketing_opt_in\n", "      - name: favourite_store\n        logicalType: string\n      - name: marketing_opt_in\n")
    shop.store = Store(shop.spark, shop.store.root, {**shop.contracts, "orders": Contract(text), "customers": Contract(more)})
    shop.put("2026-01-03", "customers", [customer(3) + ",Gold"], head=HEAD["customers"] + ",favourite_store")
    shop.store.reload(shop.paths, "customers", "2026-01-02")
    assert shop.keys("customers", "customer_id") == ["C00001", "C00002"]  # the delivery of the 3rd wasn't checked yet
    shop.run()
    assert shop.waiting() == [("orders", "SO000001", "Released")]
    assert {(r.customer_id, r.favourite_store) for r in shop.store.table("customers").collect()} == {("C00001", None), ("C00002", "Gold"), ("C00003", "Gold")}


def test_every_row_is_somewhere(shop):
    """Rows read = rows in the table + rows waiting + copies."""
    shop.put("2026-01-02", "orders", [order(1), order(1), order(2), order(3, who=9)])
    found = shop.run()["2026-01-02/orders"]
    assert found["rows_read"] == 4 == found["duplicates"] + len(shop.keys("orders", "order_id")) + len(shop.waiting())
    shop.store.publish()
    assert shop.store.table("report_waiting_rows").count() == 1
