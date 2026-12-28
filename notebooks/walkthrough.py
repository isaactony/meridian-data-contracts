# The month of the article. Every '# %%' block becomes a cell of nb_walkthrough. Run them from the top, once.
# %%
import requests
REF = "{{REF}}"
exec(requests.get(f"https://raw.githubusercontent.com/isaactony/meridian-data-contracts/{REF}/deploy/deploy.py").text)
r = attach(REF)
# %%
# Three years of history, delivered on the last day of 2025
arrive(r, "2025-12-31")
take_in(r)
# %%
# What is waiting, and why
waiting = spark.read.format("delta").load(f"{r['root']}/Tables/report_waiting_rows").filter("status = 'Open'")
waiting.groupBy("rule_key").count().orderBy("rule_key").show(truncate=False)
for rule in ("orders/customer_id.reference", "order_lines/quantity.range"):
    waiting.filter(f"rule_key = '{rule}'").select("row_key", "reason", "row_data").orderBy("row_key").show(3, truncate=False)
# %%
# The first two weeks of January
arrive(r, "2026-01-01", "2026-01-13")
take_in(r)
# %%
# 14 January: the new contracts for orders and customers are merged, so the lakehouse gets them
publish_contracts(r, REF)
r["store"].reload(files_in(f"{r['root']}/Files/landing"), "customers", "2026-01-06")
# %%
# The rest of the month
arrive(r, "2026-01-14", "2026-01-31")
take_in(r)
# %%
# Which rows are still waiting at the end of the month
waiting = spark.read.format("delta").load(f"{r['root']}/Tables/report_waiting_rows").filter("status = 'Open'")
waiting.filter("arrived_on >= '2026-01-01'").groupBy("rule_key").count().orderBy("rule_key").show(truncate=False)
