"""Creates the whole project from any Fabric notebook on a capacity, with the notebook's own identity.

    import requests
    exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-data-contracts/main/deploy/deploy.py").text)
    r = deploy()

It is safe to run again. Items are matched by name and updated in place, and existing data stays.
"""
import base64
import json
import re
import time

import requests

REPO = "isaactony/meridian-data-contracts"
WORKSPACE = "Meridian Data Contracts"
FIRST_CONTRACTS = "contracts-2026-01-01"  # the tag with the contracts as they were on 1 January
SOURCES = ("customers", "order_lines", "orders", "products", "stores")
MODULES = ("quality/contract.py", "quality/check.py", "quality/deliveries.py")


# ---------------------------------------------------------------- building definitions (no Fabric needed)

def render(text, values):
    """Fills {{NAME}} placeholders, and refuses a text that still has one."""
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", value)
    left = re.search(r"\{\{[A-Z_]+\}\}", text)
    if left:
        raise ValueError("unfilled placeholder: " + left.group())
    return text


def definition(files, fmt=None):
    parts = [{"path": path, "payload": base64.b64encode(text.encode()).decode(), "payloadType": "InlineBase64"} for path, text in files.items()]
    return {"parts": parts, **({"format": fmt} if fmt else {})}


def notebook(cells, lakehouse):
    def cell(source):
        return {"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None,
                "source": source.strip("\n").splitlines(keepends=True)}
    metadata = {"language_info": {"name": "python"}, "dependencies": {"lakehouse": lakehouse}}
    text = json.dumps({"nbformat": 4, "nbformat_minor": 5, "metadata": metadata, "cells": [cell(c) for c in cells]})
    return definition({"notebook-content.ipynb": text}, "ipynb")


# ---------------------------------------------------------------- talking to GitHub and Fabric

def raw(path, ref):
    r = requests.get(f"https://raw.githubusercontent.com/{REPO}/{ref}/{path}", timeout=60)
    r.raise_for_status()
    return r.content.decode("utf-8")


def bearer():
    return {"Authorization": "Bearer " + notebookutils.credentials.getToken("pbi")}  # noqa: F821 (exists in Fabric)


class Fabric:
    def __init__(self):
        import sempy.fabric as fabric
        self.client = fabric.FabricRestClient()
        self.ws = self.lookup("/v1/workspaces", WORKSPACE)
        if not self.ws:
            capacity = self.client.get(f"/v1/workspaces/{fabric.get_workspace_id()}").json()["capacityId"]
            self.ws = self.client.post("/v1/workspaces", json={"displayName": WORKSPACE, "capacityId": capacity}).json()["id"]

    def lookup(self, url, name):
        return next((i["id"] for i in self.client.get(url).json()["value"] if i["displayName"] == name), None)

    def finish(self, response, what):
        if response.status_code >= 300:
            raise RuntimeError(f"{what}: HTTP {response.status_code} {response.text[:400]}")
        while response.status_code == 202:
            time.sleep(3)
            state = requests.get(response.headers["Location"], headers=bearer(), timeout=60).json()
            if state.get("status") == "Failed":
                raise RuntimeError(f"{what}: {state.get('error')}")
            if state.get("status") == "Succeeded":
                return

    def ensure(self, kind, name, body=None):
        items = f"/v1/workspaces/{self.ws}/items"
        item = self.lookup(f"{items}?type={kind}", name)
        if item and body:
            self.finish(self.client.post(f"{items}/{item}/updateDefinition", json={"definition": body}), f"update {name}")
        elif not item:
            payload = {"displayName": name, "type": kind, **({"definition": body} if body else {})}
            self.finish(self.client.post(items, json=payload), f"create {name}")
            while not item:
                time.sleep(3)
                item = self.lookup(f"{items}?type={kind}", name)
        print(f"  {kind:<14}{name:<20}{item}")
        return item


# ---------------------------------------------------------------- files

def files_in(folder):
    if not notebookutils.fs.exists(folder):  # noqa: F821
        return []
    found = []
    for item in notebookutils.fs.ls(folder):  # noqa: F821
        found += files_in(item.path) if item.isDir else [item.path]
    return found


def publish_contracts(r, ref):
    """Puts the contracts of a branch or tag in the lakehouse. From then on every check uses them."""
    for source in SOURCES:
        text = raw(f"contracts/{source}.yaml", ref)
        notebookutils.fs.put(f"{r['root']}/Files/contracts/{source}.yaml", text, True)  # noqa: F821
        print(f"  {source:<12} version {re.search(r'(?m)^version: (.+)$', text).group(1)}")
    r["store"] = open_store(r["root"])


def arrive(r, first, last=None):
    """Puts the files of some days in the landing folder, the way the shop would deliver them."""
    tree = requests.get(f"https://api.github.com/repos/{REPO}/git/trees/{r['ref']}?recursive=1", timeout=60).json()["tree"]
    paths = [t["path"] for t in tree if t["path"].endswith(".csv") and first <= t["path"].split("/")[2] <= (last or first)]
    for path in paths:
        notebookutils.fs.put(f"{r['root']}/Files/landing/{path.split('/', 2)[2]}", raw(path, r["ref"]), True)  # noqa: F821
    print(f"{len(paths)} files arrived")


def open_store(root):
    spark.conf.set("spark.sql.shuffle.partitions", 8)  # noqa: F821 (the deliveries are small, so 200 parts only cost time)
    contracts = [Contract("\n".join(x.value for x in spark.read.text(p).collect())) for p in files_in(f"{root}/Files/contracts")]  # noqa: F821
    return Store(spark, f"{root}/Tables", {c.source: c for c in contracts})  # noqa: F821


# ---------------------------------------------------------------- the project

def attach(ref="main"):
    """Finds a deployed project again, for a new session."""
    for path in MODULES:
        exec(raw(path, ref), globals())
    f = Fabric()
    lakehouse = f.lookup(f"/v1/workspaces/{f.ws}/items?type=Lakehouse", "lh_quality")
    r = {"fabric": f, "lakehouse": lakehouse, "root": f"abfss://{f.ws}@onelake.dfs.fabric.microsoft.com/{lakehouse}", "ref": ref}
    if files_in(f"{r['root']}/Files/contracts"):
        r["store"] = open_store(r["root"])
    return r


def deploy(ref="main", contracts=FIRST_CONTRACTS):
    f = Fabric()
    lakehouse = f.ensure("Lakehouse", "lh_quality")
    r = attach(ref)
    if "store" not in r:
        publish_contracts(r, contracts)
    home = {"default_lakehouse": lakehouse, "default_lakehouse_name": "lh_quality", "default_lakehouse_workspace_id": f.ws}
    f.ensure("Notebook", "nb_check_deliveries", notebook(
        [f'ROOT = "{r["root"]}"', *[raw(m, ref) for m in MODULES], raw("notebooks/check_deliveries.py", ref)], home))
    if not f.lookup(f"/v1/workspaces/{f.ws}/items?type=Notebook", "nb_walkthrough"):  # an existing one holds your results
        steps = render(raw("notebooks/walkthrough.py", ref), {"REF": ref}).split("# %%\n")[1:]
        f.ensure("Notebook", "nb_walkthrough", notebook(steps, home))
    exec(raw("report/build.py", ref), globals())
    r["store"].publish()
    model = f.ensure("SemanticModel", "Contract quality", definition(model_files(f.ws, lakehouse)))  # noqa: F821
    f.ensure("Report", "Contract quality", definition(report_files(model)))  # noqa: F821
    return r


def take_in(r, until="9999-12-31"):
    """Checks what arrived, refreshes the report tables and shows the log."""
    started = time.time()
    lines = r["store"].run(files_in(f"{r['root']}/Files/landing"), until)
    r["store"].publish()
    model = r["fabric"].lookup(f"/v1/workspaces/{r['fabric'].ws}/items?type=SemanticModel", "Contract quality")
    if model:
        url = f"https://api.powerbi.com/v1.0/myorg/groups/{r['fabric'].ws}/datasets/{model}/refreshes"
        requests.post(url, headers=bearer(), json={"type": "full"}, timeout=60).raise_for_status()
    show(lines)
    print(f"\n{round(time.time() - started)} s")
