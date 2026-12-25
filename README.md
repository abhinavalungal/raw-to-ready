# RawToReady

**Raw supply chain data in, ready-to-use reports out.** RawToReady collects shipment, factory and supplier data, sets bad records aside with the reason, and turns the rest into a monthly delivery and cost report and a quarterly emissions report for each plant.

## The problem

*RawToReady is built around a realistic business scenario and runs on sample data.*

A chemicals company runs six plants across North America, Europe and Asia. Each month, management asks simple questions: Which plants are getting late deliveries? Where is freight costing too much? Each quarter, the sustainability team needs energy and emissions figures for the same plants.

The answers exist, but in three different places:

- **Shipments** arrive as spreadsheet files, and corrections turn up weeks later.
- **Factory readings** come from plant sensors, which sometimes send impossible values.
- **Supplier ratings** sit in another system that has to be asked page by page, and sometimes refuses.

So someone copies it all into one workbook by hand. A negative freight cost slips into a total. A file gets loaded twice. An old correction replaces a newer one. When two reports disagree, nobody can say which is right, because the bad rows were deleted without a note.

The company doesn't need another report. It needs **numbers it can trust, and a record of what was left out and why**. That is what RawToReady does.

## What is now automatic

| Job | How RawToReady handles it |
|---|---|
| Collecting data from three kinds of source | One command loads the files, the sensor readings and the supplier API |
| Catching bad records | 27 checks run across four datasets. A failing row is set aside with every reason it failed, never silently dropped |
| Avoiding double counting | A file that was already loaded is skipped, even after a crash halfway through |
| Handling late corrections | A newer version updates the record. An older one arriving late is ignored |
| Coping with new columns | They are added without breaking earlier data |
| Dealing with a busy supplier system | It waits and tries again when the API is overloaded |
| Producing the reports | Both are rebuilt from checked data on every run |

## What you get

**Monthly: deliveries and freight cost** (February 2026, sample data)

| Plant | Shipments | Tonnes | Freight cost per tonne | On time | Delayed |
|---|--:|--:|--:|--:|--:|
| Benelux Olefins Complex | 2 | 81.7 | $99.22 | 100% | 0 |
| East China Polymers Site | 1 | 72.0 | $77.00 | 100% | 0 |
| Great Lakes Specialty Hub | 1 | 22.0 | $120.00 | 100% | 0 |
| Gulf Coast Integrated Site | 2 | 76.0 | $92.37 | 100% | 0 |
| North Sea Coatings Plant | 1 | 14.0 | $135.00 | 0% | 1 |
| West India Packaging Hub | 1 | 29.0 | $78.00 | 100% | 0 |

North Sea Coatings Plant stands out straight away: the most expensive freight, and the only late delivery.

**Quarterly: energy and emissions** (first quarter of 2026, sample data)

| Plant | Production (t) | Energy (MWh) | Emissions (t CO2e) | Emissions per tonne |
|---|--:|--:|--:|--:|
| Benelux Olefins Complex | 9,080 | 11,345.5 | 5,956.7 | 0.656 |
| East China Polymers Site | 7,405 | 9,140.8 | 6,428.2 | 0.868 |
| Great Lakes Specialty Hub | 3,935 | 4,245.7 | 2,074.4 | 0.527 |
| Gulf Coast Integrated Site | 11,380 | 14,285.5 | 8,273.7 | 0.727 |
| North Sea Coatings Plant | 2,645 | 2,843.5 | 1,165.4 | 0.441 |
| West India Packaging Hub | 2,185 | 2,453.5 | 1,465.3 | 0.671 |

**Set aside, with the reason** (a few of the rejected records)

| Record | What was wrong |
|---|---|
| Shipment SHP-9001 | Quantity of -12.5 tonnes |
| Shipment SHP-9003 | Freight cost of -$450 |
| Sensor reading TEL-9001 | Emissions of -55 tonnes |
| Supplier SUP-9999 | Safety score of 145 out of 100, and a rating that does not exist |

## Skills used in this project

| Area | Skills and highlights |
|---|---|
| **Data** | ![PySpark](https://img.shields.io/badge/PySpark-0f766e?style=flat-square) ![Delta Lake](https://img.shields.io/badge/Delta_Lake-0f766e?style=flat-square) ![Spark SQL](https://img.shields.io/badge/Spark_SQL-0f766e?style=flat-square) ![Data Modelling](https://img.shields.io/badge/Data_Modelling-0f766e?style=flat-square)<br>Bronze, Silver and Gold layers ending in a star schema |
| **Backend** | ![Python](https://img.shields.io/badge/Python-1f6feb?style=flat-square) ![REST API Integration](https://img.shields.io/badge/REST_API_Integration-1f6feb?style=flat-square) ![Pydantic](https://img.shields.io/badge/Pydantic-1f6feb?style=flat-square)<br>Paged API reads with retries, and settings checked before a run starts |
| **Quality** | ![Testing](https://img.shields.io/badge/Testing-475569?style=flat-square) ![Data Quality](https://img.shields.io/badge/Data_Quality-475569?style=flat-square) ![CI/CD](https://img.shields.io/badge/CI%2FCD-475569?style=flat-square)<br>28 automated tests, 8 of them on real Spark, run by GitHub Actions on every push |

## How it works

```mermaid
flowchart LR
    A["Shipment and plant files: CSV"] --> B["Bronze: kept exactly as received"]
    S["Sensor readings: JSON"] --> B
    C["Supplier ratings: REST API"] --> B
    B --> D{"27 checks"}
    D -->|pass| E["Silver: one clean, current row per record"]
    D -->|fail| Q["Quarantine: row plus reasons"]
    E --> F["Gold: plants, suppliers, dates, shipments, emissions"]
    F --> M["Monthly delivery and cost report"]
    F --> N["Quarterly emissions report"]
```

| Stage | What happens |
|---|---|
| **Bronze** | Each file is added once, with its name and load time. API pages are read with waits and retries |
| **Silver** | Only new rows are read. Duplicates are reduced to the latest version, checked, then merged by business key |
| **Gold** | SQL models build a star schema and the two reports. The calendar covers every year found in the data |
| **Run log** | Every run records rows read, written and rejected, and the pass rate for each check |

### Data rules

- **Raw data is never edited.** Any report can be rebuilt from what was first received.
- **Newest wins.** A record is replaced only by the same or a later version.
- **Dates in the future are rejected**, because they would block real updates later.
- **Freight emissions are estimates**, using illustrative factors for truck, rail, barge and ocean.

### Adding a source

A new file or API is described in [`configs/pipelines.json`](configs/pipelines.json): where it is, what identifies a row and which checks apply. No pipeline code changes.

## Run it yourself

Needs Python 3.10 to 3.13 (3.11 recommended) and Java 17. On Windows, no Hadoop setup is needed.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

lakehouse demo --clean           # first load, then a second batch with late corrections and new columns
lakehouse run --use-mock-api     # a normal run, with the built-in supplier API
pytest                           # all 28 tests
```

`--clean` deletes earlier results in `data/lakehouse` before the demo starts.

### On Databricks

The [`databricks/`](databricks/) folder has four notebooks and a job definition. They follow the Databricks documentation but **have not been run on a live workspace yet**. Before creating the job, set these in [`job_workflow.json`](databricks/job_workflow.json):

- `LAKEHOUSE_STORAGE_ROOT`: cloud storage the cluster can write to.
- `node_type_id`: the current value is an Azure machine type.
- `git_url`: only if you work from a fork.

The job uses Databricks Runtime 16.4 LTS and the built-in supplier API. For a real API, set `use_mock_api` to `false` and give the cluster `SUPPLIER_API_URL` and `SUPPLIER_API_TOKEN`.

**Built with:** Python, PySpark, Delta Lake, Spark SQL, Pydantic, pytest and GitHub Actions.

## License

MIT, see [LICENSE](LICENSE).
