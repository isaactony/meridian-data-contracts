# Meridian Retail: data contracts and quality in Microsoft Fabric

Every source has a written contract, a YAML file that says which columns it delivers, of which type and with which values. Each delivery is checked against its contract before anything is loaded. Rows that keep to it go to the table of the source, and rows that break it wait in a table of their own with the reason next to them. A Power BI report shows how the sources do from day to day. Meridian Retail Co is made up, and so is the data.

![Deliveries, contracts, the check and where the rows go](images/architecture.png)

## What can happen to a delivery

| | When | What happens |
| --- | --- | --- |
| Accepted | A row keeps to the contract | It goes to the table of the source. Agreed spellings such as `yes` for `Y` are converted and counted |
| Set aside | A row breaks the contract | It waits in `quarantine` as it was delivered, with every reason. The rest of the delivery is loaded |
| Held | A required column is missing, or more than 10% of the rows, and at least ten, break the contract | Nothing is loaded. The delivery is tried again every day until it passes or is sent again |

Waiting rows are checked again every day. A row is released when the contract allows it by now, or when the customer or order it refers to has come in. It is closed as replaced when a corrected row has arrived.

## What happened when it ran

In Fabric I loaded the history up to the end of 2025 and then the deliveries of January, day by day.

| Delivery | What was wrong | Result |
| --- | --- | --- |
| History, 164,257 rows | 234 orders of unknown customers with their 433 lines, 293 quantities of zero or less | 956 rows set aside, the rest loaded |
| From 6 January | a new column `loyalty_tier` | loaded without it and noted in the log |
| 8 to 13 January | `Gift Card` was no agreed payment method | 20 orders waited, and were released on the 14th by version 1.1.0 of the contract |
| 12 January | discounts in percent instead of a fraction | order lines held, loaded from the corrected file on the 13th |
| 16 January | the customers file came a day late | 4 orders waited for their customers and were released on the 17th |
| 20 January | 4 orders with dates like `20.01.2026` | set aside, and closed when the corrected rows came on the 21st |
| 22 January | `shipping_fee` was renamed | orders and order lines held, both loaded on the 23rd |
| 27 January | 2 customers with an unknown segment and a broken email | still waiting at the end of the month, together with their 2 orders |

At the end of January 984 rows were waiting, 956 of them from the history. A day with about 190 rows took around 50 seconds.

![The report after the last delivery of January](images/report.png)

## The contracts

They follow the [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard) 3.2.0, and the tests validate them against its schema. A few things that the standard has no field for, such as accepted spellings and the 10% limit, are in its `customProperties`.

```yaml
- name: order_date
  logicalType: date
  required: true
  logicalTypeOptions: {format: yyyy-MM-dd}
  customProperties:
    - property: acceptedFormats
      value: [dd/MM/yyyy, dd-MMM-yyyy, yyyy/MM/dd]
```

A contract changes through a pull request. `quality/changes.py` compares it with the version on `main` and checks that the version number fits the change. Something stricter or removed needs a new major version, something looser or added a minor one. [This pull request](https://github.com/isaactony/meridian-data-contracts/pull/4) was opened to show how a change is refused.

![The check refuses a removed value without a major version](images/version_check.png)

## What is in here

| Folder | Contents |
| --- | --- |
| `contracts/` | one contract for each of the five sources |
| `quality/` | reading the contracts, checking rows, taking deliveries in, comparing versions |
| `notebooks/` | the daily run, and the steps of the walkthrough |
| `report/` | the semantic model and the report, built as files |
| `sources/`, `data/` | the deliveries, and the script that makes the ones of January with their faults |
| `tests/` | contracts, checks and deliveries, on local Spark |

## Run it

**In Fabric.** Run this in any notebook on a capacity. It creates the workspace `Meridian Data Contracts` with a lakehouse, two notebooks, the semantic model and the report. There are no secrets and no connections to set up.

```python
import requests
exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-data-contracts/main/deploy/deploy.py").text)
r = deploy()
```

Then run the cells of `nb_walkthrough` from the top, each of them once. The deployment starts with the first version of the contracts, and the fifth cell brings in the newer ones.

**On your own machine.** The tests need Java 17 or 21.

```bash
pip install -r requirements-dev.txt
pytest tests
```

GitHub Actions runs the same tests on every pull request.

## Good to know

- **The faults of January are planted.** The history has faults that were in the data from the start. The files of 7 to 31 January come from `sources/january.py`, which puts in one problem at a time.
- **A contract only finds what somebody wrote down.** A price that is wrong but above zero passes.
- **Waiting rows need an owner.** Nobody is told when a row is set aside. The report shows them by the team that is named in the contract.
- **A corrected row is recognised by its key.** If the key itself was wrong, the old row stays open.
- **Days are taken in one after the other.** A row may depend on one of the day before.
