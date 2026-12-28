"""Compares a changed contract with the one on the main branch, and checks that the version number says what changed.

    python quality/changes.py origin/main

A change that could make rows fail that pass today, or that takes something away from the readers of the table, needs a
new major version. A change that only allows more needs a new minor version. Changed words need a new patch version.
"""
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from contract import Contract, custom  # noqa: E402

LEVELS = ["none", "patch", "minor", "major"]


def bump(old, new):
    a, b = ([int(x) for x in v.split(".")] for v in (old, new))
    if b <= a:
        return "none"
    return "major" if b[0] > a[0] else "minor" if b[1] > a[1] else "patch"


def accepted_texts(p):
    return {str(s) for e in p.get("enum", []) for s in (e["value"], *custom(e).get("acceptedSpellings", []))}


def compare_column(name, a, b, type_a, type_b):
    if type_a != type_b:
        yield "major", f"{name}: type changed from {type_a} to {type_b}"
    if bool(a.get("required")) != bool(b.get("required")):
        yield ("major", f"{name}: is now required") if b.get("required") else ("minor", f"{name}: may now be empty")
    texts = [accepted_texts(p) for p in (a, b)]
    if texts[0] and not texts[1]:
        yield "minor", f"{name}: any value is allowed now"
    elif texts[1] and not texts[0]:
        yield "major", f"{name}: only a list of values is allowed now"
    elif texts[0] - texts[1]:
        yield "major", f"{name}: no longer allowed: {', '.join(sorted(texts[0] - texts[1]))}"
    if texts[0] and texts[1] - texts[0]:
        yield "minor", f"{name}: now also allowed: {', '.join(sorted(texts[1] - texts[0]))}"
    x, y = (p.get("logicalTypeOptions", {}) for p in (a, b))
    for key, tighter in (("minimum", max), ("exclusiveMinimum", max), ("maximum", min), ("exclusiveMaximum", min)):
        if x.get(key) != y.get(key):
            narrow = key not in x or (key in y and tighter(x[key], y[key]) == y[key])
            yield "major" if narrow else "minor", f"{name}: {key} changed from {x.get(key, 'none')} to {y.get(key, 'none')}"
    if x.get("pattern") != y.get("pattern"):
        yield "major" if y.get("pattern") else "minor", f"{name}: the pattern changed"
    dates = [{p.get("logicalTypeOptions", {}).get("format"), *custom(p).get("acceptedFormats", [])} for p in (a, b)]
    if dates[0] != dates[1]:
        yield "major" if dates[0] - dates[1] else "minor", f"{name}: other date formats"
    if a.get("relationships", []) != b.get("relationships", []):
        yield "major" if b.get("relationships") else "minor", f"{name}: the reference changed"
    for key in ("letterCase", "ignoredCharacters"):
        if custom(a).get(key) != custom(b).get(key):
            yield "major", f"{name}: {key} changed"


def compare(old, new):
    """Returns [(level, sentence)] for two versions of the same contract."""
    a, b = ({p["name"]: p for p in c.columns} for c in (old, new))
    found = [("major", f"{n}: column removed") for n in a if n not in b]
    found += [("major", f"{n}: new column that is required") if b[n].get("required") else ("minor", f"{n}: new column") for n in b if n not in a]
    for n in a:
        if n in b:
            found += compare_column(n, a[n], b[n], old.spark_type(a[n]), new.spark_type(b[n]))
    if old.keys != new.keys:
        found.append(("major", f"the key changed from {', '.join(old.keys)} to {', '.join(new.keys)}"))
    checks = [{r.rule_id: r for r in c.rules if r.kind in ("condition", "delivery")} for c in (old, new)]
    for n in sorted(checks[0].keys() | checks[1].keys()):
        x, y = (c.get(n) for c in checks)
        if x and y and (x.condition, x.metric, x.operator, x.limit, x.unit, x.severity) == (y.condition, y.metric, y.operator, y.limit, y.unit, y.severity):
            continue
        strict = y is not None and y.severity == "error"
        found.append(("major" if strict else "minor", f"{n}: rule {'removed' if not y else 'added' if not x else 'changed'}"))
    if (old.hold_above, old.hold_from) != (new.hold_above, new.hold_from):
        found.append(("minor", "other limits for holding a delivery"))
    if not found and old.document != new.document:
        found.append(("patch", "only words changed"))
    return found


def judge(old, new):
    """Returns (problem or None, changes)."""
    found = compare(old, new)
    needed = max((level for level, _ in found), key=LEVELS.index, default="none")
    given = bump(old.version, new.version)
    if LEVELS.index(given) >= LEVELS.index(needed):
        return None, found
    return f"needs a new {needed} version, but goes from {old.version} to {new.version}", found


def main(base):
    failed = False
    names = subprocess.run(["git", "ls-tree", "--name-only", base, "contracts/"], capture_output=True, text=True, check=True).stdout.split()
    for path in sorted({*names, *map(str, Path("contracts").glob("*.yaml"))}):
        if path not in names:
            print(f"{path}: new contract")
        elif not Path(path).exists():
            print(f"{path}: FAILED, a contract is retired by its status, not by deleting the file")
            failed = True
        else:
            before = subprocess.run(["git", "show", f"{base}:{path}"], capture_output=True, text=True, check=True).stdout
            old, new = Contract(before), Contract(Path(path).read_text(encoding="utf-8"))
            problem, found = judge(old, new)
            print(f"{path}: {'FAILED, ' + problem if problem else 'ok' if found else 'unchanged'}")
            for level, text in found:
                print(f"    {level:<6} {text}")
            failed |= bool(problem)
    return failed


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
