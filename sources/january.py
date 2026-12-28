"""Writes the deliveries of 7 to 31 January 2026, with the mistakes that the article is about. Same output every time.

    python sources/january.py
"""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

SHOP = Path(__file__).resolve().parent.parent / "data" / "shop"
CUSTOMER = "customer_id,first_name,last_name,email,phone,city,region,segment,signup_date,marketing_opt_in,loyalty_tier".split(",")
ORDER = "order_id,order_date,customer_id,store_id,channel,payment_method,order_status,shipping_fee".split(",")
LINE = "order_id,line_number,product_id,quantity,unit_price,discount_pct".split(",")
FIRST = ["Amani", "Brian", "Wanjiru", "Tom", "Ruth", "Grace", "Samuel", "Nia"]
LAST = ["Hughes", "Kamau", "Otieno", "Patel", "Walker", "Mensah", "King", "Lopez"]
CITIES = {"Leeds": "North", "Manchester": "North", "Brighton": "South", "Norwich": "East", "Exeter": "West", "Coventry": "Central"}


def read(path):
    with open(SHOP / path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def write(day, name, columns, rows, header=None):
    folder = SHOP / str(day)
    folder.mkdir(parents=True, exist_ok=True)
    with open(folder / f"{name}.csv", "w", encoding="utf-8", newline="") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(header or columns)
        out.writerows([r[c] for c in columns] for r in rows)


def main(seed=26):
    rnd = random.Random(seed)
    price = {r["product_id"]: f"{float(''.join(ch for ch in r['list_price'] if ch in '0123456789.')):.2f}" for r in read("2025-12-31/products.csv")}
    known = sorted({r["customer_id"] for r in read("2025-12-31/customers.csv")})
    next_customer, next_order = 6019, 153464
    for day in (date(2026, 1, 7) + timedelta(days=n) for n in range(25)):
        n = day.day
        customers, orders, lines = [], [], []
        for _ in range(rnd.randint(3, 6)):
            city = rnd.choice(list(CITIES))
            cid = f"C{next_customer:05}"
            name, phone = (rnd.choice(FIRST), rnd.choice(LAST)), f"07{rnd.randint(400, 999)} {rnd.randint(100000, 999999)}"
            segment, opt_in, tier = rnd.choice(["Consumer", "Consumer", "Small Business"]), rnd.choice(["Y", "N", ""]), rnd.choice(["Bronze", "Silver", "Gold"])
            customers.append(dict(zip(CUSTOMER, (cid, *name, f"{cid.lower()}@example.com", phone, city, CITIES[city], segment, str(day), opt_in, tier))))
            next_customer += 1
        buyers = [c["customer_id"] for c in customers] + rnd.sample(known, 70)
        for i in range(rnd.randint(58, 70)):
            online, oid = rnd.random() < 0.35, f"SO{next_order:06}"
            next_order += 1
            orders.append(dict(zip(ORDER, (oid, str(day), buyers[i], "ST016" if online else f"ST{rnd.randint(1, 15):03}", "Online" if online else "Store",
                                           rnd.choices(["Card", "Digital Wallet", "Cash", "Bank Transfer"], [62, 20, 12, 6])[0], "Completed", "4.99" if online else "0.00"))))
            for number, product in enumerate(rnd.sample(list(price), rnd.choices([1, 2, 3, 4], [50, 28, 14, 8])[0]), 1):
                quantity = rnd.choices([rnd.randint(1, 5), 0, -1], [992, 4, 4])[0]  # the till writes 0 or -1 now and then
                lines.append(dict(zip(LINE, (oid, number, product, quantity, price[product], rnd.choices(["0.00", "0.05", "0.10", "0.20"], [55, 15, 20, 10])[0]))))
        known += [c["customer_id"] for c in customers]

        if n >= 8:  # the shop starts to sell gift cards and tells nobody
            for o in rnd.sample(orders, rnd.randint(2, 4)):
                o["payment_method"] = "Gift Card"
        if n == 27:
            customers[1]["segment"] = "Business"
            customers[2]["email"] = customers[2]["email"].replace("@", " at ")
        late_customers = n == 16  # the customer file is a day late
        if not late_customers:
            write(day, "customers", CUSTOMER, customers)
        else:
            write(day + timedelta(days=1), "customers_2026-01-16", CUSTOMER, customers)
        if n == 12:  # discounts in percent, corrected the next day
            write(day + timedelta(days=1), "order_lines_2026-01-12", LINE, lines)
            lines = [{**r, "discount_pct": f"{float(r['discount_pct']) * 100:.2f}"} for r in lines]
        write(day, "order_lines", LINE, lines)
        if n == 20:  # one store types its dates another way, and sends the rows again
            write(day + timedelta(days=1), "orders_2026-01-20", ORDER, orders[10:14])
            orders = [{**o, "order_date": "20.01.2026"} if 10 <= i < 14 else o for i, o in enumerate(orders)]
        if n == 22:  # a renamed column, repaired the next day
            write(day + timedelta(days=1), "orders_2026-01-22", ORDER, orders)
            write(day, "orders", ORDER, orders, header=[c if c != "shipping_fee" else "delivery_fee" for c in ORDER])
        else:
            write(day, "orders", ORDER, orders)


if __name__ == "__main__":
    main()
