"""Reads a contract file and turns it into rules. Plain Python, so it also runs in the pull request check."""
import re
from dataclasses import dataclass

import yaml

SPARK_TYPES = {"string": "string", "integer": "int", "number": "decimal(18,4)", "date": "date", "boolean": "boolean"}
OPERATORS = {"mustBe": "=", "mustBeGreaterThan": ">", "mustBeGreaterOrEqualTo": ">=", "mustBeLessThan": "<", "mustBeLessOrEqualTo": "<="}


class ContractError(Exception):
    """The contract asks for something that this project can't check. Better to stop than to skip a rule."""


@dataclass(frozen=True)
class Rule:
    """`condition` is Spark SQL that is true for a good row. A rule about a whole delivery has a metric instead."""
    rule_id: str
    column: str
    kind: str
    severity: str
    description: str
    condition: str = ""
    metric: str = ""
    operator: str = ""
    limit: float = 0
    unit: str = "rows"


def quote(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def custom(element):
    return {p["property"]: p["value"] for p in element.get("customProperties", [])}


def limits(options):
    """Returns the SQL comparisons and the words for them."""
    names = {"minimum": (">=", "at least"), "exclusiveMinimum": (">", "more than"), "maximum": ("<=", "at most"), "exclusiveMaximum": ("<", "less than")}
    found = [(names[k], v) for k, v in options.items() if k in names]
    return [f"{sign} {v}" for (sign, _), v in found], " and ".join(f"{words} {v}" for (_, words), v in found)


def column_rules(p):
    name, options = p["name"], p.get("logicalTypeOptions", {})
    col, raw = f"`{name}`", f"`_raw_{name}`"

    def rule(kind, description, condition):
        return Rule(f"{name}.{kind}", name, kind, "error", description, condition)
    if p.get("required"):
        yield rule("required", f"{name} is filled in", f"{raw} IS NOT NULL")
    if p["logicalType"] == "date":
        formats = [options["format"], *custom(p).get("acceptedFormats", [])]
        yield rule("type", f"{name} is a date written as {' or '.join(formats)}", f"{raw} IS NULL OR {col} IS NOT NULL")
    elif p["logicalType"] != "string":
        yield rule("type", f"{name} is {'an integer' if p['logicalType'] == 'integer' else 'a ' + p['logicalType']}", f"{raw} IS NULL OR {col} IS NOT NULL")
    if p.get("enum"):
        values = [str(e["value"]) for e in p["enum"]]
        yield rule("allowed", f"{name} is one of {', '.join(values)}", f"{col} IS NULL OR {col} IN ({', '.join(map(quote, values))})")
    if options.get("pattern"):
        yield rule("pattern", f"{name} looks like {options['pattern']}", f"{col} IS NULL OR {col} RLIKE {quote(options['pattern'])}")
    signs, words = limits(options)
    if signs:
        yield rule("range", f"{name} is {words}", f"{col} IS NULL OR ({' AND '.join(f'{col} {s}' for s in signs)})")
    for r in p.get("relationships", []):
        yield rule("reference", f"{name} exists in {r['to'].split('.')[0]}", f"{col} IS NULL OR `_found_{name}`")


def quality_rule(q, column=""):
    severity, text = q.get("severity", "error"), q["description"].rstrip(".")
    if q.get("type") == "custom" and q["engine"] == "spark":
        return Rule(q["id"], column, "condition", severity, text, q["implementation"]["condition"])
    operator = next((k for k in OPERATORS if k in q), None)
    if q.get("metric") not in ("missingValues", "rowCount") or not operator:
        raise ContractError(f"{q['id']}: only missingValues, rowCount and spark conditions are supported")
    return Rule(q["id"], column, "delivery", severity, text, metric=q["metric"], operator=OPERATORS[operator], limit=q[operator], unit=q.get("unit", "rows"))


class Contract:
    def __init__(self, text):
        self.text, self.document = text, yaml.safe_load(text)
        self.schema = self.document["schema"][0]
        self.source, self.version = self.schema["name"], self.document["version"]
        self.owner = self.document["team"]["name"]
        self.columns = self.schema["properties"]
        self.names = [p["name"] for p in self.columns]
        self.keys = [p["name"] for p in sorted((p for p in self.columns if p.get("primaryKey")), key=lambda p: p.get("primaryKeyPosition", 1))]
        self.references = {p["name"]: r["to"] for p in self.columns for r in p.get("relationships", [])}
        settings = custom(self.schema)
        self.hold_above, self.hold_from = settings.get("holdAbovePercent", 0), settings.get("holdFromRows", 1)
        self.rules = [r for p in self.columns for r in column_rules(p)]
        self.rules.append(Rule("key.unique", ", ".join(self.keys), "unique", "error", f"{' and '.join(self.keys)} together identify one row"
                               if len(self.keys) > 1 else f"{self.keys[0]} identifies one row", "_same_key = 1"))
        self.rules += [quality_rule(q, p["name"]) for p in self.columns for q in p.get("quality", [])]
        self.rules += [quality_rule(q) for q in self.schema.get("quality", [])]
        ids = [r.rule_id for r in self.rules]
        if len(ids) != len(set(ids)):
            raise ContractError(f"{self.source}: two rules have the same id")

    def spark_type(self, p):
        return p.get("physicalType") or SPARK_TYPES[p["logicalType"]]


def load_order(contracts):
    """A source comes after the sources it refers to."""
    order, left = [], dict(contracts)
    while left:
        ready = [n for n, c in left.items() if all(to.split(".")[0] in order for to in c.references.values())]
        if not ready:
            raise ContractError(f"these contracts refer to each other, or to a source without a contract: {', '.join(left)}")
        order += sorted(ready)
        for n in ready:
            del left[n]
    return order


def date_shape(fmt):
    """yyyy-MM-dd becomes a pattern, so that 2026-1-5 is not taken for a date in that format."""
    return "^" + re.sub("yyyy|MMM|MM|dd", lambda m: {"yyyy": r"\d{4}", "MMM": "[A-Z][a-z]{2}", "MM": r"\d{2}", "dd": r"\d{2}"}[m.group()], re.escape(fmt).replace(r"\-", "-")) + "$"
