"""The semantic model and the report, written as the files that Fabric accepts as item definitions."""
import json

COLUMNS = {  # Direct Lake tables. A leading underscore hides a column from the people who build reports.
    "report_days": {"day": "dateTime"},
    "report_sources": {"source": "string", "source_name": "string", "owner": "string", "version": "string"},
    "report_rules": {"rule_key": "string", "_source": "string", "rule_id": "string", "kind": "string", "severity": "string", "description": "string"},
    "deliveries": {"unit": "string", "_source": "string", "delivery_date": "dateTime", "arrived_on": "dateTime", "attempt": "int64", "checked_on": "dateTime", "status": "string",
                   "reason": "string", "contract_version": "string", "_rows_read": "int64", "_duplicates": "int64", "_accepted": "int64", "_set_aside": "int64", "notes": "string"},
    "report_results": {"_rule_key": "string", "_source": "string", "arrived_on": "dateTime", "attempt": "int64", "_rows_checked": "int64", "_rows_failed": "int64", "passed": "boolean"},
    "report_waiting_rows": {"_row_id": "string", "_source": "string", "row_key": "string", "delivery_date": "dateTime", "arrived_on": "dateTime", "status": "string",
                            "closed_on": "dateTime", "reason_number": "int64", "_rule_key": "string", "reason": "string", "row_data": "string"},
}
RELATIONS = [("deliveries", "source", "report_sources", "source"), ("deliveries", "arrived_on", "report_days", "day"),
             ("report_results", "rule_key", "report_rules", "rule_key"), ("report_results", "source", "report_sources", "source"),
             ("report_results", "arrived_on", "report_days", "day"), ("report_waiting_rows", "source", "report_sources", "source"),
             ("report_waiting_rows", "rule_key", "report_rules", "rule_key")]
FIRST = "deliveries[attempt] = 1"
OPEN_AT_DAY = """VAR lastDay = MAX ( report_days[day] )
RETURN CALCULATE (
    DISTINCTCOUNT ( report_waiting_rows[row_id] ),
    report_waiting_rows[arrived_on] <= lastDay,
    ISBLANK ( report_waiting_rows[closed_on] ) || report_waiting_rows[closed_on] > lastDay{extra}
)"""
BROKEN = """VAR failed = CALCULATE ( SUM ( report_results[rows_failed] ), report_results[attempt] = 1, report_rules[severity] = "error" )
RETURN IF ( failed > 0, failed )"""
MEASURES = {
    "Rows delivered": (f"CALCULATE ( SUM ( deliveries[rows_read] ) - SUM ( deliveries[duplicates] ), {FIRST} )", "#,0"),
    "Rows accepted at once": (f"CALCULATE ( SUM ( deliveries[accepted] ), {FIRST} )", "#,0"),
    "Accepted at once %": ("DIVIDE ( [Rows accepted at once], [Rows delivered] )", "0.0%"),
    "Held deliveries": (f'CALCULATE ( COUNTROWS ( deliveries ), {FIRST}, deliveries[status] = "Held" )', "#,0"),
    "Waiting rows": (OPEN_AT_DAY.format(extra=""), "#,0"),
    "Waiting rows without the history": (OPEN_AT_DAY.format(extra=",\n    report_waiting_rows[arrived_on] >= DATE ( 2026, 1, 1 )"), "#,0"),
    "Rows that broke the rule": (BROKEN, "#,0"),
    "Rows waiting now": ('CALCULATE ( DISTINCTCOUNT ( report_waiting_rows[row_id] ), report_waiting_rows[status] = "Open" )', "#,0"),
}
REPORT = "https://developer.microsoft.com/json-schemas/fabric/item/report/"
INK, QUIET, BLUE = "#1F2937", "#6B7280", "#1D5B8F"


# ---------------------------------------------------------------- semantic model

def model_files(workspace, lakehouse):
    def table(name, columns):
        found = []
        for column, kind in columns.items():
            source = column.lstrip("_")
            found.append({"name": source, "dataType": kind, "sourceColumn": source, "summarizeBy": "none", **({"isHidden": True} if column[0] == "_" else {}),
                          **({"formatString": "d mmm yyyy"} if kind == "dateTime" else {})})
        t = {"name": name, "columns": found, "partitions": [{"name": name, "mode": "directLake", "source": {"type": "entity", "entityName": name, "expressionSource": "Lakehouse"}}]}
        if name == "deliveries":
            t["measures"] = [{"name": n, "expression": dax.split("\n"), "formatString": fmt} for n, (dax, fmt) in MEASURES.items()]
        return t
    url = f"https://onelake.dfs.fabric.microsoft.com/{workspace}/{lakehouse}"
    model = {"culture": "en-GB", "collation": "Latin1_General_100_BIN2_UTF8", "defaultPowerBIDataSourceVersion": "powerBI_V3",
             "tables": [table(n, c) for n, c in COLUMNS.items()],
             "expressions": [{"name": "Lakehouse", "kind": "m", "expression": ["let", f'    Source = AzureStorage.DataLake("{url}")', "in", "    Source"]}],
             "relationships": [{"name": f"{a}_{b}_{d}", "fromTable": a, "fromColumn": b, "toTable": c, "toColumn": d} for a, b, c, d in RELATIONS]}
    return {"definition.pbism": json.dumps({"version": "4.0", "settings": {}}), "model.bim": json.dumps({"compatibilityLevel": 1604, "model": model}, indent=1)}


# ---------------------------------------------------------------- report

def literal(value):
    text = "true" if value is True else "false" if value is False else f"'{value}'" if isinstance(value, str) else f"{value}D"
    return {"expr": {"Literal": {"Value": text}}}


def color(value):
    return {"solid": {"color": literal(value)}}


def field(name):
    """'table.column' or the name of a measure."""
    if name in MEASURES:
        return {"field": {"Measure": {"Expression": {"SourceRef": {"Entity": "deliveries"}}, "Property": name}}, "queryRef": f"deliveries.{name}", "nativeQueryRef": name}
    table, column = name.split(".")
    return {"field": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}}, "queryRef": name, "nativeQueryRef": column}


def visual(name, kind, box, roles, title=None, objects=None, sort=None, only=None, names=None):
    x, y, width, height = box
    state = {}
    for role, fields in roles.items():
        state[role] = {"projections": [{**field(f), **({"displayName": names[f]} if names and f in names else {}), **({"active": True} if role in ("Category", "Rows") else {})} for f in fields]}
    query = {"queryState": state}
    if sort:
        query["sortDefinition"] = {"sort": [{"field": field(sort[0])["field"], "direction": sort[1]}], "isDefaultSort": False}
    head = [{"properties": {"show": literal(bool(title)), **({"text": literal(title), "fontSize": literal(12), "bold": literal(True), "fontColor": color(INK)} if title else {})}}]
    body = {"$schema": REPORT + "definition/visualContainer/2.4.0/schema.json", "name": name, "position": {"x": x, "y": y, "z": 0, "width": width, "height": height, "tabOrder": 0},
            "visual": {"visualType": kind, "query": query, "objects": {k: [{"properties": v}] for k, v in (objects or {}).items()},
                       "visualContainerObjects": {"title": head}, "drillFilterOtherVisuals": True}}
    if only:  # a filter on one column, e.g. ("deliveries.status", "Held")
        column, *values = only
        entity, prop = column.split(".")
        source = {"Column": {"Expression": {"SourceRef": {"Source": "t"}}, "Property": prop}}
        where = {"Condition": {"In": {"Expressions": [source], "Values": [[{"Literal": {"Value": f"'{v}'"}}] for v in values]}}}
        body["filterConfig"] = {"filters": [{"name": f"only_{prop}", "field": field(column)["field"], "type": "Categorical",
                                             "filter": {"Version": 2, "From": [{"Name": "t", "Entity": entity, "Type": 0}], "Where": [where]}}]}
    return body


def heading(name, box, text, size=20):
    x, y, width, height = box
    run = {"value": text, "textStyle": {"fontSize": f"{size}pt", "fontWeight": "bold" if size > 12 else "normal", "color": INK if size > 12 else QUIET}}
    return {"$schema": REPORT + "definition/visualContainer/2.4.0/schema.json", "name": name, "position": {"x": x, "y": y, "z": 0, "width": width, "height": height, "tabOrder": 0},
            "visual": {"visualType": "textbox", "objects": {"general": [{"properties": {"paragraphs": [{"textRuns": [run]}]}}]}, "drillFilterOtherVisuals": True}}


def slicer(name, box, column, title):
    return visual(name, "slicer", box, {"Values": [column]}, objects={"data": {"mode": literal("Dropdown")}, "header": {"show": literal(True), "text": literal(title)}})


def card(name, box, measure, title):
    return visual(name, "card", box, {"Values": [measure]}, title, {
        "labels": {"fontSize": literal(24), "color": color(BLUE), "labelDisplayUnits": literal(1)}, "categoryLabels": {"show": literal(False)}})


AXES = {"categoryAxis": {"showAxisTitle": literal(False)}, "valueAxis": {"showAxisTitle": literal(False)}}
PAGES = {
    "quality": ("Quality over time", [
        heading("title", (20, 12, 700, 48), "Do the deliveries keep to their contracts?"),
        slicer("source", (980, 8, 280, 60), "report_sources.source_name", "Source"),
        card("delivered", (20, 76, 235, 92), "Rows delivered", "Rows delivered"),
        card("accepted", (271, 76, 235, 92), "Accepted at once %", "Accepted at once"),
        card("held", (522, 76, 235, 92), "Held deliveries", "Deliveries held"),
        card("open", (773, 76, 235, 92), "Rows waiting now", "Rows waiting now"),
        visual("share", "lineChart", (20, 180, 740, 250), {"Category": ["report_days.day"], "Series": ["report_sources.source_name"], "Y": ["Accepted at once %"]},
               "Rows accepted at once, by day of arrival", {**AXES, "legend": {"show": literal(True), "position": literal("Top"), "showTitle": literal(False)}},
               only=("report_sources.source_name", "Customers", "Orders", "Order lines")),
        visual("rules", "barChart", (776, 180, 484, 250), {"Category": ["report_rules.description"], "Y": ["Rows that broke the rule"]}, "Rows that broke a rule", {
            **AXES, "labels": {"show": literal(True)}, "categoryAxis": {"showAxisTitle": literal(False), "maxMarginFactor": literal(50)}}, sort=("Rows that broke the rule", "Descending")),
        visual("waiting", "clusteredColumnChart", (20, 442, 740, 262), {"Category": ["report_days.day"], "Y": ["Waiting rows without the history"]},
               "Rows that were waiting at the end of each day, without the history", {**AXES, "labels": {"show": literal(True)}, "dataPoint": {"defaultColor": color(BLUE)}}),
        visual("heldlist", "tableEx", (776, 442, 484, 262), {"Values": ["deliveries.unit", "deliveries.reason"]}, "Deliveries that were held", only=("deliveries.status", "Held"),
               names={"deliveries.unit": "Delivery", "deliveries.reason": "Reason"}),
    ]),
    "waiting": ("Waiting rows", [
        heading("title2", (20, 12, 700, 48), "Rows that wait for their owner"),
        slicer("owner", (980, 8, 280, 60), "report_sources.owner", "Owner"),
        visual("byowner", "barChart", (20, 80, 1240, 170), {"Category": ["report_rules.description"], "Y": ["Rows waiting now"]}, "What is wrong with them",
               {**AXES, "labels": {"show": literal(True)}, "categoryAxis": {"showAxisTitle": literal(False), "maxMarginFactor": literal(50)}}, sort=("Rows waiting now", "Descending")),
        visual("rows", "tableEx", (20, 262, 1240, 442), {"Values": ["report_waiting_rows.arrived_on", "report_sources.source_name", "report_waiting_rows.row_key", "report_waiting_rows.reason",
                                                                      "report_waiting_rows.row_data"]}, "The rows as they were delivered", only=("report_waiting_rows.status", "Open"),
               sort=("report_waiting_rows.arrived_on", "Descending"),
               names={"report_waiting_rows.arrived_on": "Arrived", "report_sources.source_name": "Source", "report_waiting_rows.row_key": "Key", "report_waiting_rows.reason": "Reason",
                      "report_waiting_rows.row_data": "Row"}),
    ]),
}


def report_files(model):
    files = {
        "definition.pbir": {"$schema": REPORT + "definitionProperties/2.0.0/schema.json", "version": "4.0",
                            "datasetReference": {"byConnection": {"connectionString": f"semanticmodelid={model}"}}},
        "definition/version.json": {"$schema": REPORT + "definition/versionMetadata/1.0.0/schema.json", "version": "2.0.0"},
        "definition/report.json": {"$schema": REPORT + "definition/report/3.0.0/schema.json", "themeCollection": {}, "settings": {"useStylableVisualContainerHeader": True}},
        "definition/pages/pages.json": {"$schema": REPORT + "definition/pagesMetadata/1.0.0/schema.json", "pageOrder": list(PAGES), "activePageName": next(iter(PAGES))},
    }
    for page, (title, visuals) in PAGES.items():
        files[f"definition/pages/{page}/page.json"] = {"$schema": REPORT + "definition/page/2.0.0/schema.json", "name": page, "displayName": title, "displayOption": "FitToPage",
                                                       "height": 720, "width": 1280}
        for v in visuals:
            files[f"definition/pages/{page}/visuals/{v['name']}/visual.json"] = v
    return {path: json.dumps(body, indent=1) for path, body in files.items()}
