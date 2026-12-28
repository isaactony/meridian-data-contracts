"""Takes deliveries in, day by day. Good rows go to the table of the source, the others wait in `quarantine`."""
import re
from dataclasses import dataclass
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import functions as F

try:
    from check import check, measure
    from contract import load_order
except ImportError:  # in Fabric all modules are cells of one notebook
    pass

TABLES = {
    "deliveries": "unit string, source string, delivery_date date, arrived_on date, attempt int, checked_on date, status string, reason string, "
                  "contract_version string, rows_read int, duplicates int, accepted int, set_aside int, notes string, checked_at timestamp",
    "quality_results": "unit string, source string, delivery_date date, arrived_on date, attempt int, contract_version string, rule_id string, "
                       "column_name string, kind string, severity string, rows_checked int, rows_failed int, passed boolean",
    "quarantine": "row_id string, source string, row_key string, delivery_date date, arrived_on date, unit string, status string, closed_on date, "
                  "contract_version string, reasons array<struct<rule_id:string,severity:string,reason:string>>, row_data string",
}


@dataclass(frozen=True)
class Unit:
    """All files of one source that arrived on one day for one delivery date."""
    source: str
    arrived_on: str
    delivery_date: str
    paths: tuple

    @property
    def name(self):
        return f"{self.arrived_on}/{self.source}" + (f"/{self.delivery_date}" if self.delivery_date != self.arrived_on else "")


def units(paths, sources):
    """landing/2026-01-13/order_lines_2026-01-12.csv arrived on the 13th and holds the order lines of the 12th."""
    found = {}
    for path in sorted(paths):
        day, file = path.split("/")[-2:]
        stem = file.removesuffix(".csv")
        source = max((s for s in sources if stem == s or stem.startswith(s + "_")), key=len, default=None)
        if not source or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
            print(f"  skipped, no contract covers this file: {day}/{file}")
            continue
        suffix = stem[len(source) + 1:]
        key = (source, day, suffix if re.fullmatch(r"\d{4}-\d{2}-\d{2}", suffix) else day)
        found.setdefault(key, []).append(path)
    return [Unit(*k, tuple(v)) for k, v in found.items()]


class Store:
    def __init__(self, spark, root, contracts):
        self.spark, self.root, self.contracts = spark, root, contracts
        for name, columns in TABLES.items():
            self.create_table(name, columns)
        for c in contracts.values():
            self.prepare_table(c)

    def path(self, name):
        return f"{self.root}/{name}"

    def table(self, name):
        return self.spark.read.format("delta").load(self.path(name))

    def create_table(self, name, columns):
        """By writing no rows to the path, because the catalog of a Fabric lakehouse refuses CREATE TABLE on a path."""
        if not DeltaTable.isDeltaTable(self.spark, self.path(name)):
            self.spark.createDataFrame([], columns).write.format("delta").save(self.path(name))

    def prepare_table(self, c):
        """The table has the columns of the contract. A column that a newer version adds is added here too."""
        wanted = {p["name"]: c.spark_type(p) for p in c.columns}
        meta = "_delivery_date date, _arrived_on date, _unit string, _contract_version string"
        self.create_table(c.source, ", ".join(f"`{n}` {t}" for n, t in wanted.items()) + ", " + meta)
        new = [n for n in wanted if n not in self.table(c.source).columns]
        if new:
            empty = self.spark.createDataFrame([], ", ".join(f"`{n}` {wanted[n]}" for n in new))
            empty.write.format("delta").mode("append").option("mergeSchema", True).save(self.path(c.source))

    # ------------------------------------------------------------ reading and writing rows

    def read(self, unit):
        frames = [self.spark.read.option("header", True).option("escape", '"').csv(p) for p in unit.paths]
        rows = frames[0]
        for f in frames[1:]:
            rows = rows.unionByName(f, allowMissingColumns=True)
        columns = rows.columns
        return columns, rows.select("*", F.to_json(F.struct(*[F.col(f"`{c}`") for c in columns])).alias("_row_data"), F.lit(unit.delivery_date).cast("date").alias("_delivery_date"),
                                    F.lit(unit.arrived_on).cast("date").alias("_arrived_on"), F.lit(unit.name).alias("_unit"))

    def check(self, rows, c):
        references = {column: self.table(to.split(".")[0]).select(F.col(to.split(".")[1]).alias("key")) for column, to in c.references.items()}
        return check(rows, c, references)

    def accept(self, rows, c):
        """An older delivery never replaces the row of a newer one."""
        good = (rows.filter((F.col("_copy") == 1) & (F.size("_reasons") == 0))
                .select(*c.names, "_delivery_date", "_arrived_on", "_unit", F.lit(c.version).alias("_contract_version")))
        (DeltaTable.forPath(self.spark, self.path(c.source)).alias("t")
         .merge(good.alias("s"), " AND ".join(f"t.`{k}` = s.`{k}`" for k in c.keys))
         .whenMatchedUpdateAll("s._delivery_date >= t._delivery_date").whenNotMatchedInsertAll().execute())

    def set_aside(self, rows, c):
        """The row is kept as it was delivered, with every reason, not only the first."""
        key = F.concat_ws("|", *[F.coalesce(F.col(f"_raw_{k}"), F.lit("")) for k in c.keys])
        bad = (rows.filter((F.col("_copy") == 1) & (F.size("_reasons") > 0))
               .select(F.sha2(F.concat_ws("\n", "_unit", "_row_data"), 256).alias("row_id"), F.lit(c.source).alias("source"), key.alias("row_key"),
                       F.col("_delivery_date").alias("delivery_date"), F.col("_arrived_on").alias("arrived_on"), F.col("_unit").alias("unit"),
                       F.lit("Open").alias("status"), F.lit(None).cast("date").alias("closed_on"), F.lit(c.version).alias("contract_version"),
                       F.col("_reasons").alias("reasons"), F.col("_row_data").alias("row_data")))
        (DeltaTable.forPath(self.spark, self.path("quarantine")).alias("t").merge(bad.alias("s"), "t.row_id = s.row_id")
         .whenNotMatchedInsertAll().execute())

    def write_log(self, name, rows):
        self.spark.createDataFrame(rows, TABLES[name]).write.format("delta").mode("append").save(self.path(name))

    # ------------------------------------------------------------ one delivery

    def take_in(self, unit, checked_on, attempt=1):
        """Returns the line for the log. A held delivery leaves no rows behind, in no table."""
        c = self.contracts[unit.source]
        columns, raw = self.read(unit)
        lost = [p["name"] for p in c.columns if p.get("required") and p["name"] not in columns]
        notes = [f"column not in the contract: {n}" for n in columns if n not in c.names]
        notes += [f"column missing: {p['name']}" for p in c.columns if not p.get("required") and p["name"] not in columns]
        day = [date.fromisoformat(d) for d in (unit.delivery_date, unit.arrived_on)]
        results, rows = [], None
        if lost:
            totals = {"rows_read": raw.count(), "duplicates": 0, "accepted": 0, "set_aside": 0}
            hold = f"column missing: {', '.join(lost)}"
        else:
            rows = self.check(raw, c).cache()
            totals, results = measure(rows, c)
            broken = [r for r in c.rules if r.kind == "delivery" and not next(x[6] for x in results if x[0] == r.rule_id)]
            notes += [f"not true: {r.description}" for r in broken if r.severity != "error"]
            hold = "; ".join(f"not true: {r.description}" for r in broken if r.severity == "error")
            share = 100 * totals["set_aside"] / max(1, totals["accepted"] + totals["set_aside"])
            if totals["set_aside"] >= c.hold_from and share > c.hold_above:
                worst = max((x for x in results if x[2] not in ("delivery", "converted") and x[3] == "error"), key=lambda x: x[5])
                hold = f"{share:.0f}% of the rows break the contract, most often {worst[0]}"
        if attempt > 1 and hold:  # still held, and the log says so already
            return None
        if hold:
            totals["accepted"] = totals["set_aside"] = 0
        else:
            self.set_aside(rows, c)
            self.accept(rows, c)
        if rows is not None:
            rows.unpersist()
        DeltaTable.forPath(self.spark, self.path("quality_results")).delete((F.col("unit") == unit.name) & (F.col("attempt") == attempt))
        if results:
            self.write_log("quality_results", [(unit.name, unit.source, *day, attempt, c.version, *x) for x in results])
        line = {"unit": unit.name, "status": "Held" if hold else "Loaded", "contract_version": c.version, **totals, "reason": hold or None, "notes": "; ".join(notes) or None}
        self.write_log("deliveries", [(unit.name, unit.source, *day, attempt, date.fromisoformat(checked_on), line["status"], line["reason"], c.version,
                                       totals["rows_read"], totals["duplicates"], totals["accepted"], totals["set_aside"], line["notes"], self.now())])
        return line

    def now(self):
        return self.spark.sql("SELECT current_timestamp()").collect()[0][0]

    # ------------------------------------------------------------ rows and deliveries that wait

    def retry_rows(self, c, checked_on):
        """Checks the waiting rows of a source again. The contract may allow them by now, or the missing customer may have come."""
        quarantine = DeltaTable.forPath(self.spark, self.path("quarantine"))
        waiting = quarantine.toDF().filter((F.col("source") == c.source) & (F.col("status") == "Open"))
        fields = ", ".join(f"`{n}` string" for n in c.names)
        raw = (waiting.select("row_id", "row_key", F.from_json("row_data", fields).alias("d"), F.col("row_data").alias("_row_data"), F.col("delivery_date").alias("_delivery_date"),
                              F.col("arrived_on").alias("_arrived_on"), F.col("unit").alias("_unit"))
               .select("d.*", F.col("row_id").alias("_row_id"), F.col("row_key").alias("_row_key"), "_row_data", "_delivery_date", "_arrived_on", "_unit").cache())
        if raw.isEmpty():
            raw.unpersist()
            return {"released": 0, "replaced": 0}
        in_table = (self.table(c.source).select(F.concat_ws("|", *[F.col(k).cast("string") for k in c.keys]).alias("_table_key"), F.col("_arrived_on").alias("_newer")))
        replaced = raw.join(in_table, (F.col("_row_key") == F.col("_table_key")) & (F.col("_newer") > F.col("_arrived_on"))).select("_row_id", F.lit("Replaced").alias("status"))
        rest = raw.join(replaced.select("_row_id"), "_row_id", "left_anti")
        rows = self.check(rest, c).cache()
        good = rows.filter((F.col("_copy") == 1) & (F.size("_reasons") == 0)).select("_row_id", F.lit("Released").alias("status"))
        closed = [(r[0], r[1]) for r in replaced.union(good).distinct().collect()]
        done = {"released": sum(s == "Released" for _, s in closed), "replaced": sum(s == "Replaced" for _, s in closed)}
        if closed:
            changes = self.spark.createDataFrame(closed, "row_id string, status string")
            self.accept(rows, c)
            (quarantine.alias("t").merge(changes.alias("s"), "t.row_id = s.row_id")
             .whenMatchedUpdate(set={"status": "s.status", "closed_on": F.lit(checked_on).cast("date")}).execute())
        rows.unpersist()
        raw.unpersist()
        return done

    def run(self, paths, until="9999-12-31"):
        """Takes in everything that arrived and wasn't checked yet, oldest day first."""
        log = {}
        for r in self.table("deliveries").select("unit", "status", "attempt").collect():
            if r["attempt"] >= log.get(r["unit"], (0, ""))[0]:
                log[r["unit"]] = (r["attempt"], r["status"])
        every = [u for u in units(paths, self.contracts) if u.arrived_on <= until]
        days = sorted({u.arrived_on for u in every if u.name not in log}) or sorted({u.arrived_on for u in every})[-1:]
        lines = []
        for day in days:
            for source in load_order(self.contracts):
                mine = sorted((u for u in every if u.source == source and u.arrived_on <= day), key=lambda u: (u.arrived_on, u.delivery_date))
                for u in mine:
                    attempt, status = log.get(u.name, (0, None))
                    resent = any(o.delivery_date == u.delivery_date and o.arrived_on > u.arrived_on for o in mine)
                    if status == "Loaded" or (status == "Held" and resent):
                        continue
                    line = self.take_in(u, day, attempt + 1)
                    if line:
                        log[u.name] = (attempt + 1, line["status"])
                        lines.append(line)
                back = self.retry_rows(self.contracts[source], day)
                if any(back.values()):
                    lines.append({"unit": f"{day}/{source}", "status": "Waiting rows", **back})
        return lines

    def reload(self, paths, source, since):
        """Checks deliveries that are in already with the current contract, for example to fetch a column that was agreed later."""
        c = self.contracts[source]
        loaded = {r["unit"] for r in self.table("deliveries").filter("status = 'Loaded'").select("unit").collect()}
        for u in units(paths, self.contracts):
            if u.source == source and u.arrived_on >= since and u.name in loaded:
                rows = self.check(self.read(u)[1], c).cache()
                self.accept(rows, c)
                rows.unpersist()
                print(f"  {u.name} read again with version {c.version}")

    # ------------------------------------------------------------ tables for the report

    def publish(self):
        """Writes small flat tables for Power BI, because Direct Lake can't read a column that holds a list."""
        def save(df, name):
            df.coalesce(1).write.format("delta").mode("overwrite").option("overwriteSchema", True).save(self.path(name))
        create = self.spark.createDataFrame
        save(create([(c.source, c.document["name"], c.owner, c.version) for c in self.contracts.values()], "source string, source_name string, owner string, version string"), "report_sources")
        save(create([(f"{c.source}/{r.rule_id}", c.source, r.rule_id, r.kind, r.severity, r.description) for c in self.contracts.values() for r in c.rules],
                    "rule_key string, source string, rule_id string, kind string, severity string, description string"), "report_rules")
        save(self.table("deliveries").selectExpr("explode(sequence(min(arrived_on), max(arrived_on))) AS day"), "report_days")
        save(self.table("quality_results").withColumn("rule_key", F.concat_ws("/", "source", "rule_id")), "report_results")
        save(self.table("quarantine").select("*", F.posexplode("reasons").alias("position", "why"))
             .select("row_id", "source", "row_key", "delivery_date", "arrived_on", "status", "closed_on", (F.col("position") + 1).alias("reason_number"),
                     F.concat_ws("/", "source", "why.rule_id").alias("rule_key"), F.col("why.reason").alias("reason"), "row_data"), "report_waiting_rows")


def show(lines):
    print(f"{'delivery':<36}{'result':<9}{'contract':<10}{'rows':>7}{'loaded':>8}{'aside':>7}")
    for x in lines:
        if x["status"] == "Waiting rows":
            print(f"    waiting rows of {x['unit'].split('/')[1]}: {x['released']} released, {x['replaced']} replaced by a corrected row")
            continue
        print(f"{x['unit']:<36}{x['status']:<9}{x['contract_version']:<10}{x['rows_read']:>7}{x['accepted']:>8}{x['set_aside']:>7}")
        for text in (x["reason"], x["notes"]):
            if text:
                print(f"    {text}")
