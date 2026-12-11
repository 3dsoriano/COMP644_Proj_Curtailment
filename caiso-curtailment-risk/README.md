# Day-Ahead Curtailment Risk Index

Predicting wasted solar and wind energy on the California grid (CAISO), one day ahead.
COMP 644 (Big Data) final project, California State University, Northridge.

**Question.** Using only information known when the Day-Ahead Market closes, can we classify each daytime hour of
tomorrow as **none**, **low** or **high** curtailment? Curtailment is solar and wind power the grid throws away because
there is more than it can use. The work is framed around California's SB 100 goal of 100% clean electricity by 2045.

## Team

| Name | Role |
|---|---|
| Daniel Barcelona Soriano | [add your role] |
| [teammate] | [role] |
| [teammate] | [role] |

## Results at a glance

Time-ordered test period 2025-10-19 to 2026-09-30 (4,767 hours). Macro F1 is the main metric.

| Model | Macro F1 | Accuracy |
|---|---|---|
| Majority class | 0.200 | 0.428 |
| Persistence (class 48 h ago) | 0.707 | 0.701 |
| **Random Forest (Spark MLlib)** | **0.722** | **0.713** |

The gain over persistence is small (+0.015), from one time split without confidence intervals. Weather added no
measurable gain. See [results/](results/) and the figures in [docs/figures/](docs/figures/).

## Architecture

![Architecture diagram](docs/architecture.png)

```mermaid
flowchart LR
    A["Public sources<br/>CAISO (gridstatus), EIA-930, Meteostat"] --> B["Bronze<br/>raw CSV, monthly files"]
    B --> C["Silver<br/>typed Parquet, UTC"]
    C --> D["Gold (Spark)<br/>joins, windows, pivots<br/>16,262 hourly rows"]
    D --> E["Spark MLlib<br/>Random Forest"]
    D --> F["Structured Streaming<br/>replay and scoring"]
    E --> G["Results<br/>metrics and charts"]
    F --> G
```

## Dataset sources

All data is public and pulled through APIs. Nothing is downloaded by hand.

| Source | Access | Data | Silver rows |
|---|---|---|---|
| CAISO load forecast | [`gridstatus`](https://github.com/gridstatus/gridstatus) `get_load_forecast` | Day-ahead demand forecast | 67,919 |
| CAISO solar and wind forecast | `gridstatus` OASIS `renewables_forecast_dam` | Day-ahead solar and wind MW | 162,095 |
| CAISO curtailment | `gridstatus` `get_curtailment`, `get_curtailment_legacy` | Hourly curtailed MWh (label) | 68,975 |
| EIA-930 neighbor grids | [EIA Open Data API v2](https://www.eia.gov/opendata/), BAs PACW, NEVP, AZPS, BPAT | Actual demand and day-ahead forecast | 542,702 |
| Weather | [Meteostat](https://meteostat.net), Los Angeles and San Francisco | Observed temperature, humidity, wind, precipitation | 135,888 |

Range: August 2023 to September 2026 (the solar/wind forecast has no earlier data). Total silver rows: 977,579.
The hourly modeling table has 16,262 rows and 31 predictors.

**Size.** The raw folder of the final run totaled 1.056 GB. Of that, 1.006 GB is 17 days of all-node day-ahead price
files from an earlier attempt, which are loaded but not used as features: those prices are published after the market
clears and partly encode the answer. The five sources used for modeling are about 0.05 GB raw. The report states this.

## Storage and schema decisions

- **Bronze:** raw CSV, one file per month (or per day for prices), written atomically through a hidden `.part` file so an
  interrupted run never leaves a half-written file. Reruns skip months already present.
- **Silver:** typed Parquet with snappy compression. All timestamps are UTC. Nodal prices (optional) are partitioned by
  `year_month`. Columnar Parquet allows column pruning and fast Spark scans.
- **Gold:** one row per daytime hour (`hour_start`), built with Spark joins on a UTC hour key. Features: demand, solar,
  wind and renewable forecasts, renewable share, net demand and its 1 h and 3 h ramps, gap to the day's lowest net
  demand, calendar fields, neighbor-grid forecasts, weather, and the label from 48 hours earlier.
- **Label:** none (under 1 MWh), high (at or above 712 MWh, the 75th percentile of curtailed hours in the training
  period), low in between. Daytime hours only.
- **Leakage rules:** actuals lagged 48 hours, load forecasts published at least 12 hours before the hour, thresholds
  computed on the training period only, time-ordered split (earliest 70% trains).

## Course requirements

| Requirement | Where |
|---|---|
| At least 1 GB of raw public data in a columnar or distributed store | Raw 1.056 GB; Parquet silver layer. 1.006 GB is unused price files (see Size) |
| Spark jobs with 2+ non-trivial transformations | Window functions (`row_number`, `lag`, `min over`), pivots, multi-source joins, `percentile_approx` |
| Streaming component | Spark Structured Streaming replay of 8 test days: JSON in, scored Parquet out, daily rollup |
| MLlib model with metrics | Random Forest, 200 trees, class weights, macro F1 against two baselines |
| Dashboard or summary report | Charts in `docs/figures/`, tables in `results/`, final report |
| README with setup, dataset source, architecture | This file |

## Setup

Requirements: Python 3.10 or newer, Java 17 or newer (Spark needs it), and a free
[EIA API key](https://www.eia.gov/opendata/register.php).

```bash
git clone <this repo>
cd caiso-curtailment-risk
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export EIA_API_KEY=<your key>      # never commit the key
jupyter lab notebooks/caiso_big_data_pipeline.ipynb
```

Without a key the notebook skips the EIA source and still runs.

## Run

Open [`notebooks/caiso_big_data_pipeline.ipynb`](notebooks/caiso_big_data_pipeline.ipynb) and run the cells in order.
Run the **preflight** cell first: it tests each source on one day. The first run pulls data from public APIs and can
take a long time; pulls are resumable, so rerunning skips finished months. Spark runs in local mode.

Outputs are written next to where you run the notebook: `data/` (bronze, silver, gold, stream), `models/`, `results/`
and `figures/`. The first three are not committed except `results/`.

## Repository layout

```
notebooks/   the full pipeline in one notebook
results/     metrics, confusion matrix, feature importance, pipeline facts
docs/        architecture diagram, figures, final report and slides
data/        generated by the notebook (git-ignored)
models/      saved MLlib pipeline (git-ignored)
```

## Limitations

- Spark ran in local mode on one machine, with local Parquet. HDFS and a cluster were not used.
- One time split, no confidence intervals and no hyperparameter tuning.
- Weather is observed, not forecast. The test year contains the strongest spring in the data.
- About 3.5 years of data; CAISO changed its curtailment report on 2025-06-01.

## Security

The EIA key is read from the `EIA_API_KEY` environment variable and must never be committed. `.env` is git-ignored.
