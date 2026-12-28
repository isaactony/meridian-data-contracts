"""The contracts themselves, the check on their changes, and the definitions that go to Fabric. No Spark needed."""
import json
import re

import pytest
import yaml
from jsonschema.validators import validator_for

import build
import deploy
import january
from changes import judge
from conftest import ROOT, contract
from contract import Contract, ContractError, load_order

NAMES = [p.stem for p in sorted((ROOT / "contracts").glob("*.yaml"))]


@pytest.mark.parametrize("name", NAMES)
def test_contract_follows_the_open_standard(name):
    schema = json.loads((ROOT / "tests/schema/odcs-json-schema-v3.2.0.json").read_text(encoding="utf-8"))
    errors = list(validator_for(schema)(schema).iter_errors(yaml.safe_load(contract(name).text)))
    assert [e.message for e in errors] == []
    assert contract(name).source == name and contract(name).keys


def test_sources_are_checked_after_what_they_refer_to(contracts):
    order = load_order(contracts)
    assert order.index("customers") < order.index("orders") < order.index("order_lines")


def test_a_rule_that_can_not_be_checked_is_refused():
    with pytest.raises(ContractError, match="only missingValues"):
        Contract(contract("orders").text.replace("metric: rowCount", "metric: duplicateValues"))


@pytest.mark.parametrize("source, old, new, version, problem", [
    ("orders", "          - value: Cash\n", "", "1.9.0", "major"),
    ("orders", "          - value: Cash\n", "", "2.0.0", None),
    ("orders", "          - value: Cash\n", "          - value: Cash\n          - value: Voucher\n", "1.8.1", "minor"),
    ("orders", "          - value: Cash\n", "          - value: Cash\n          - value: Voucher\n", "1.9.0", None),
    ("orders", "maximum: 50", "maximum: 40", "1.9.0", "major"),
    ("orders", "maximum: 50", "maximum: 60", "1.9.0", None),
    ("customers", "physicalType: table", "physicalType: table\n    description: text", "1.8.0", "patch"),
    ("customers", "      - name: phone\n        logicalType: string\n", "      - name: phone\n        logicalType: string\n        required: true\n", "1.9.0", "major"),
    ("order_lines", "decimal(5,2)", "decimal(5,4)", "1.9.0", "major"),
])
def test_the_version_has_to_tell_what_changed(source, old, new, version, problem):
    before = re.sub("(?m)^version: .+$", "version: 1.8.0", contract(source).text)
    assert old in before
    found, _ = judge(Contract(before), Contract(before.replace(old, new).replace("version: 1.8.0", f"version: {version}")))
    assert (found is None) if problem is None else (f"new {problem} version" in found)


def test_january_can_be_written_again(tmp_path, monkeypatch):
    before = {p.relative_to(january.SHOP): p.read_text(encoding="utf-8") for p in january.SHOP.glob("*/*.csv")}
    for name in ("products", "customers"):
        (tmp_path / "2025-12-31").mkdir(exist_ok=True)
        (tmp_path / f"2025-12-31/{name}.csv").write_text((january.SHOP / f"2025-12-31/{name}.csv").read_text(encoding="utf-8"), encoding="utf-8")
    monkeypatch.setattr(january, "SHOP", tmp_path)
    january.main()
    written = {p.relative_to(tmp_path): p.read_text(encoding="utf-8") for p in tmp_path.glob("2026*/*.csv")}
    assert len(written) > 70 and all(before[k] == v for k, v in written.items())


def test_the_report_only_uses_what_the_model_has():
    files = {**build.report_files("model"), **build.model_files("workspace", "lakehouse")}
    model = json.loads(files["model.bim"])["model"]
    known = {f"{t['name']}.{c['name']}" for t in model["tables"] for c in t["columns"]} | {f"deliveries.{m}" for m in build.MEASURES}
    used = set(re.findall(r'"queryRef": "([^"]+)"', "".join(files.values())))
    assert used and used <= known
    for dax, _ in build.MEASURES.values():
        assert {f"{t}.{c}" for t, c in re.findall(r"(\w+)\[(\w+)\]", dax)} <= known
    for a, b, c, d in build.RELATIONS:
        assert {f"{a}.{b}", f"{c}.{d}"} <= known


def test_notebooks_and_modules_compile():
    steps = deploy.render((ROOT / "notebooks/walkthrough.py").read_text(encoding="utf-8"), {"REF": "main"}).split("# %%\n")[1:]
    for text in [*steps, (ROOT / "notebooks/check_deliveries.py").read_text(encoding="utf-8"), *[(ROOT / m).read_text(encoding="utf-8") for m in deploy.MODULES]]:
        compile(text, "cell", "exec")
    with pytest.raises(ValueError, match="unfilled"):
        deploy.render("{{REF}}", {})
