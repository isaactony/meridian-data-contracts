"""Checks rows against a contract. Every column comes in as text, exactly as it was delivered."""
from pyspark.sql import Window
from pyspark.sql import functions as F

try:
    from contract import custom, date_shape, quote
except ImportError:  # in Fabric all modules are cells of one notebook
    pass


def converted(p, sql_type):
    """Returns the SQL for the typed value, and the SQL that tells whether the text had to be converted."""
    raw, options, extra = f"`_raw_{p['name']}`", p.get("logicalTypeOptions", {}), custom(p)
    if p["logicalType"] == "date":
        first, *others = [options["format"], *extra.get("acceptedFormats", [])]
        tries = [f"WHEN {raw} RLIKE {quote(date_shape(f))} THEN CAST(try_to_timestamp({raw}, {quote(f)}) AS date)" for f in (first, *others)]
        return f"CASE {' '.join(tries)} END", f"NOT {raw} RLIKE {quote(date_shape(first))}"
    if p["logicalType"] != "string":
        text = raw
        if extra.get("ignoredCharacters"):
            text = f"trim(translate({raw}, {quote(extra['ignoredCharacters'])}, ''))"
        # 2.0 as an integer is fine, 2.5 is not, and a third decimal in a price is not rounded away
        exact = f"try_cast({text} AS decimal(28,8))"
        value = f"CASE WHEN {exact} = try_cast({exact} AS {sql_type}) THEN try_cast({exact} AS {sql_type}) END"
        return value, f"{text} <> {raw}"
    if p.get("enum"):
        lower = (lambda s: f"lower({s})") if extra.get("letterCase") == "ignore" else (lambda s: s)
        pairs = [(s, e["value"]) for e in p["enum"] for s in (e["value"], *custom(e).get("acceptedSpellings", []))]
        value = f"CASE {' '.join(f'WHEN {lower(raw)} = {lower(quote(s))} THEN {quote(v)}' for s, v in pairs)} ELSE {raw} END"
        return value, f"{value} <> {raw}"
    if extra.get("letterCase") == "lower":
        return f"lower({raw})", f"lower({raw}) <> {raw}"
    return raw, "false"


def with_types(df, contract):
    """Adds the raw text as _raw_<column> and the converted value as <column>. Empty text counts as missing."""
    raw = [F.expr(f"nullif(trim(`{n}`), '')").alias(f"_raw_{n}") if n in df.columns else F.lit(None).cast("string").alias(f"_raw_{n}") for n in contract.names]
    keep = [c for c in df.columns if c.startswith("_")]
    rows = df.select(*keep, *raw)
    parts = {p["name"]: converted(p, contract.spark_type(p)) for p in contract.columns}
    rows = rows.select("*", *[F.expr(value).alias(name) for name, (value, _) in parts.items()])
    return rows.select("*", *[F.expr(f"coalesce({name_changed}, false)").alias(f"_changed_{name}") for name, (_, name_changed) in parts.items()])


def reason(rule, contract):
    """The sentence that the owner of the source gets to read."""
    if rule.kind == "unique":
        return F.concat(F.lit("different rows have the same "), F.lit(rule.column))
    if rule.kind == "condition":
        return F.lit(f"not true: {rule.description[0].lower()}{rule.description[1:]}")
    if rule.kind == "required":
        return F.lit(f"{rule.column} is empty")
    said = {"allowed": "is not an agreed value", "pattern": "has the wrong form", "reference": f"is not in {contract.references.get(rule.column, '.').split('.')[0]}",
            "type": "can't be read as agreed", "range": rule.description.replace(f"{rule.column} is", "must be")}[rule.kind]
    return F.concat(F.lit(f"{rule.column} {said}: "), F.coalesce(F.col(f"_raw_{rule.column}"), F.lit("")))


def check(df, contract, references):
    """Each row gets _reasons, a list that is empty if the row keeps to the contract.

    `references` is {column: DataFrame with one column `key`}.
    """
    rows = with_types(df, contract)
    data = [f"`{n}`" for n in contract.names] + [f"_raw_{n}" for n in contract.names if n not in contract.keys]
    # rows that are equal after conversion are one row that was sent twice
    typed = Window.partitionBy(*contract.keys, F.to_json(F.struct(*[F.coalesce(F.col(n).cast("string"), F.col(f"_raw_{n}")).alias(n) for n in contract.names])))
    rows = rows.withColumn("_copy", F.row_number().over(typed.orderBy(*data)))
    same_key = Window.partitionBy(*[f"_raw_{k}" for k in contract.keys])
    rows = rows.withColumn("_same_key", F.sum(F.when(F.col("_copy") == 1, 1).otherwise(0)).over(same_key))
    for column, keys in references.items():
        known = keys.select(F.col("key").alias(f"_key_{column}"), F.lit(True).alias(f"_found_{column}")).distinct()
        rows = rows.join(known, F.col(column) == F.col(f"_key_{column}"), "left").drop(f"_key_{column}").withColumn(f"_found_{column}", F.coalesce(f"_found_{column}", F.lit(False)))
    failed = [r for r in contract.rules if r.kind != "delivery"]
    tests = [F.when(~F.coalesce(F.expr(r.condition), F.lit(r.kind == "condition")),
                    F.struct(F.lit(r.rule_id).alias("rule_id"), F.lit(r.severity).alias("severity"), reason(r, contract).alias("reason"))) for r in failed]
    rows = rows.withColumn("_all", F.filter(F.array(*tests), lambda x: x.isNotNull()))
    return (rows.withColumn("_reasons", F.filter("_all", lambda x: x.severity == "error"))
            .withColumn("_notes", F.filter("_all", lambda x: x.severity != "error")).drop("_all"))


def measure(rows, contract):
    """One pass over the checked rows. Returns (totals, results), one result per rule and one per converted column."""
    count = {"read": F.count("*"), "copies": F.sum((F.col("_copy") > 1).cast("int")),
             "aside": F.sum(((F.col("_copy") == 1) & (F.size("_reasons") > 0)).cast("int"))}
    first = F.col("_copy") == 1
    for i, r in enumerate(contract.rules):
        if r.kind == "delivery":
            missing = F.col(f"_raw_{r.column}").isNull() if r.metric == "missingValues" else F.lit(True)
            count[f"r{i}"] = F.sum((first & missing).cast("int"))
        else:
            count[f"r{i}"] = F.sum((first & F.array_contains(F.concat("_reasons.rule_id", "_notes.rule_id"), r.rule_id)).cast("int"))
    for i, n in enumerate(contract.names):
        count[f"c{i}"] = F.sum((first & F.col(f"_changed_{n}") & F.col(n).isNotNull()).cast("int"))
    found = {k: v or 0 for k, v in rows.agg(*[v.alias(k) for k, v in count.items()]).collect()[0].asDict().items()}
    checked = found["read"] - found["copies"]
    results = []
    for i, r in enumerate(contract.rules):
        n = found[f"r{i}"]
        if r.kind != "delivery":
            results.append((r.rule_id, r.column, r.kind, r.severity, checked, n, n == 0))
            continue
        value = 100 * n / checked if r.unit == "percent" and checked else n
        kept = {"=": value == r.limit, ">": value > r.limit, ">=": value >= r.limit, "<": value < r.limit, "<=": value <= r.limit}[r.operator]
        results.append((r.rule_id, r.column, r.kind, r.severity, checked, n if r.metric == "missingValues" else 0, kept))
    results += [(f"{n}.converted", n, "converted", "info", checked, found[f"c{i}"], True) for i, n in enumerate(contract.names) if found[f"c{i}"]]
    return {"rows_read": found["read"], "duplicates": found["copies"], "set_aside": found["aside"], "accepted": checked - found["aside"]}, results
