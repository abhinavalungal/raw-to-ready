# RawToReady

[![CI](https://github.com/abhinavalungal/raw-to-ready/actions/workflows/ci.yml/badge.svg)](https://github.com/abhinavalungal/raw-to-ready/actions/workflows/ci.yml)

**Different clients, different formats, one emissions report.** RawToReady takes vessel and voyage data from clients who each send it their own way, translates it into one shared layout, sets bad records aside with the reason, and prepares the emissions reports.

![Report overview: CO2 by client and month, CO2 intensity by vessel, and voyages to review](docs/images/report-overview.png)

*Charts drawn from the demo's report tables. RawToReady produces the tables; it doesn't include a dashboard.*

## The problem

*A personal project, based on a problem common in maritime emissions reporting. Every vessel, client and figure here is made up.*

As an emissions reporting team grows, it takes on more clients, more vessels and more outside sources. Each one has its own file format, column names and rules. One client sends a spreadsheet with `departure_date`; the next sends nested JSON that calls it `Departed`.

The usual answer is a separate script for each source. That works for the first few. Then:

- **Every new client means more code**, mostly repeating what the last script did.
- **Every format change means a manual fix**, often found only after a report looks wrong.
- **Mistakes slip through:** the same voyage counted twice, an old correction replacing a newer one, or a slipped decimal point that turns 52.4 tonnes of fuel into 524.

What the team needs is **one reusable pipeline that is told about each source, instead of being rebuilt for it**.

So in RawToReady, a source is described in a configuration file: where it is, what its columns are called and which checks it must pass. The pipeline does the rest.

## Tech stack

| Area | Tools | Used for |
|---|---|---|
| **Language** | ![Python](https://img.shields.io/badge/Python-1f6feb?style=flat-square&logo=python&logoColor=white) ![SQL](https://img.shields.io/badge/SQL-1f6feb?style=flat-square) | Pipeline code in Python, report models in SQL |
| **Processing** | ![PySpark 3.5](https://img.shields.io/badge/PySpark_3.5-0f766e?style=flat-square&logo=apachespark&logoColor=white) ![Spark SQL](https://img.shields.io/badge/Spark_SQL-0f766e?style=flat-square&logo=apachespark&logoColor=white) | Cleaning, checking and merging the data, and building the reports |
| **Storage** | ![Delta Lake](https://img.shields.io/badge/Delta_Lake-0f766e?style=flat-square) | Bronze, Silver and Gold tables that can be updated safely and read as they were at an earlier version |
| **Sources** | ![CSV](https://img.shields.io/badge/CSV-1f6feb?style=flat-square) ![JSON](https://img.shields.io/badge/JSON-1f6feb?style=flat-square&logo=json&logoColor=white) ![REST API](https://img.shields.io/badge/REST_API-1f6feb?style=flat-square) | Client files, and the verifier's API read page by page with retries |
| **Configuration** | ![Pydantic](https://img.shields.io/badge/Pydantic-1f6feb?style=flat-square&logo=pydantic&logoColor=white) | The configuration file is checked before a run starts |
| **Quality** | ![pytest](https://img.shields.io/badge/pytest-475569?style=flat-square&logo=pytest&logoColor=white) ![Ruff](https://img.shields.io/badge/Ruff-475569?style=flat-square&logo=ruff&logoColor=white) ![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-475569?style=flat-square&logo=githubactions&logoColor=white) | 29 automated tests, 9 of them on real Spark, run on every push |
| **Cloud** | ![Databricks](https://img.shields.io/badge/Databricks-b45309?style=flat-square&logo=databricks&logoColor=white) | Four notebooks and a job definition, not yet run on a live workspace |

## What is now automatic

| Job | How RawToReady handles it |
|---|---|
| Bringing different formats together | Each source's names are mapped to the shared ones, so CSV and nested JSON end up in one voyage table |
| Adding a client | A new block in the configuration file, with no new pipeline code |
| Catching bad records | 31 checks across four sources. A failing row is set aside with every reason it failed, never silently dropped |
| Avoiding double counting | A file already loaded is skipped, and a voyage sent twice is kept once |
| Handling corrections | A newer version updates the voyage. An older one arriving late is ignored |
| Coping with new columns | They are added without breaking earlier data |
| Reading the verifier's API | It reads page by page, and waits and tries again when the API is busy |
| Knowing what to look at | Voyages that are unverified, rejected or don't match the verifier's figure are listed with the reason |

## What you get

Three reports: CO2 by client each month, CO2 by vessel each quarter, and a list of voyages that need a person to look at them.

<details>
<summary><b>See the figures as tables</b></summary>

**Monthly, by client** (sample data)

| Month | Client | Voyages | Distance (nm) | Fuel (t) | CO2 (t) | Verified |
|---|---|--:|--:|--:|--:|--:|
| Jan 2026 | Client A | 4 | 13,520 | 1,092.5 | 3,405.8 | 4 of 4 |
| Jan 2026 | Client B | 3 | 15,610 | 2,073.6 | 6,462.2 | 3 of 3 |
| Feb 2026 | Client A | 3 | 6,860 | 574.5 | 1,791.9 | 3 of 3 |
| Feb 2026 | Client B | 3 | 11,400 | 1,568.1 | 4,887.4 | 2 of 3 |

**Quarterly, by vessel** (first quarter of 2026, sample data)

| Vessel | Type | Voyages | CO2 (t) | Grams of CO2 per tonne of capacity per nautical mile |
|---|---|--:|--:|--:|
| MV Alder | Bulk carrier | 3 | 4,681.5 | 3.57 |
| MV Birch | Bulk carrier | 3 | 2,090.2 | 4.17 |
| MV Cedar | General cargo | 4 | 417.2 | 9.59 |
| MT Maple | Oil tanker | 3 | 5,312.0 | 3.73 |
| MT Rowan | Product tanker | 3 | 2,674.0 | 5.43 |
| MV Willow | Container ship | 3 | 8,533.5 | 9.57 |

**Voyages to review** (some of the nine listed)

| Voyage | Why it is listed |
|---|---|
| MV Willow 002 | Reported CO2 is 5.7% below the verified figure |
| MT Rowan 002 | The verifier rejected the report |
| MV Alder 003 | Verification is pending |
| IMO 9900179, voyage 001 | The vessel is not in the register |

</details>

The slipped decimal point shows why this list matters. The first batch reports 524 tonnes of fuel for one of MV Birch's voyages, the figure doesn't match the verifier's, and the voyage is listed. The correction to 52.4 arrives in the second batch and the voyage drops off the list.

## Adding a client

![Client A sends CSV and Client B sends nested JSON; both become rows in one shared voyage table](docs/images/two-formats-one-table.png)

This is how Client B's nested JSON is translated, from [`configs/pipelines.json`](configs/pipelines.json):

```json
"name": "client_b_voyages",
"source_type": "batch_json",
"silver_table": "voyages",
"column_map": {
  "imo_number": "ImoNo",
  "voyage_no": "VoyageRef",
  "departure_date": "Departed",
  "departure_port": "Route.From",
  "hfo_t": "Fuel.HFO"
}
```

The full entry also lists the column types and checks.

**What configuration can't do yet:** convert units or unusual date formats, or read column names that contain spaces. A client who reports fuel in kilograms would still need code.

## How it works

```mermaid
flowchart TB
    A["Client A: CSV"] --> R["Bronze: kept as received"]
    B["Client B: nested JSON"] --> R
    C["Verifier: REST API"] --> R
    R --> M["Translate to shared column names"]
    M --> D{"31 checks"}
    D -->|pass| S["Silver: one current row per voyage"]
    D -->|fail| Q["Set aside, with reasons"]
    S --> F["Gold: vessels, dates, voyages and CO2"]
    F --> G["Client, vessel and review reports"]
```

| Stage | What happens |
|---|---|
| **Bronze** | Each file is added once, with its name and load time. API pages are read with waits and retries |
| **Silver** | Only new rows are read. Names are translated, repeats are reduced to the latest version, and rows are checked, then merged by vessel and voyage number |
| **Gold** | SQL models match voyages to the vessel register and the verifier's figures, work out CO2 and build the reports |
| **Run log** | Every run records rows read, written and rejected, and how often each check failed |

### Data rules

- **CO2 comes from fuel burned**, using the IMO default factors: 3.114 for heavy fuel oil (HFO) and 3.206 for marine gas oil (MGO).
- **A voyage is identified by vessel and voyage number together**, because every ship has a voyage 001.
- **Newest wins.** A voyage is replaced only by the same or a later version.
- **Dates in the future are rejected**, because they would block real updates later.
- **Nothing disappears.** A voyage with no matching vessel or verification stays in the figures and goes on the review list.
- **Raw data is never edited**, so any report can be rebuilt from what was first received.

## Run it yourself

Needs Python 3.10 to 3.13 (3.11 recommended) and Java 17. On Windows, no Hadoop setup is needed.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

lakehouse demo --clean           # first load, then a second batch with corrections and new columns
lakehouse run --use-mock-api     # a normal run, with the built-in verifier API
pytest                           # all 29 tests
```

`--clean` deletes earlier results in `data/lakehouse` before the demo starts.

### On Databricks

The [`databricks/`](databricks/) folder has four notebooks and a job definition. They follow the Databricks documentation but **have not been run on a live workspace yet**. Before creating the job, set these in [`job_workflow.json`](databricks/job_workflow.json):

- `LAKEHOUSE_STORAGE_ROOT`: cloud storage the cluster can write to.
- `node_type_id`: the current value is an Azure machine type.
- `git_url`: only if you work from a fork.

The job uses Databricks Runtime 16.4 LTS and the built-in verifier API. For a real API, set `use_mock_api` to `false` and give the cluster `VERIFIER_API_URL` and `VERIFIER_API_TOKEN`.

## License

MIT, see [LICENSE](LICENSE).
