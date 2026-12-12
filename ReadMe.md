# Bundesliga forecasting and market research

This Python project tests whether football results can predict future matches
more accurately than bookmaker probabilities. It also collects fixtures,
player statistics, injuries and odds for research across five European leagues.

**Start with the offline benchmark.** The Bundesliga experiments use public
CSV files. Once downloaded, they require no API keys or local database.
The reporting commands simulate historical outcomes and place no orders.

## Setup

From the repository root, use Python 3.12 in a virtual environment. The
following commands work in Bash. On Windows PowerShell, activate with
`.venv\Scripts\Activate.ps1` instead of the second command.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install pandas numpy scipy httpx duckdb requests python-dotenv pytest
python -m pytest -q
```

The test suite uses synthetic inputs for player coverage and time cutoffs.
Run the benchmark separately to check real historical results.

## Choose an experiment

Follow the [data download and checksum instructions](docs/bundesliga.md)
first. Keep the same shell open so `$data` points to the eight season files.
Use fresh output paths for each run.

| Question | Command | Where to look |
| --- | --- | --- |
| Which model forecasts match results best? | `python -m src.benchmark "$data"` | Validation, test and season scores in the terminal |
| How do the probabilities compare with historical prices? | `python -m src.markets "$data" "$data/markets"` | [Calibration, returns and selection ledger](docs/bundesliga.md#market-research) |
| Does discounting older seasons or adjusting promoted clubs help? | `python -m src.seasonality "$data" "$data/seasons"` | [Validation and historical comparisons](docs/seasonality.md) |
| Do player ratings and absences improve forecasts? | [Run with a warehouse and team mapping](docs/bundesliga.md#optional-squad-experiment) | Compare Squad and MatchedM3 on identical fixtures |

## From observations to forecasts

```mermaid
flowchart TD
    A[Historical match results] --> B[Apply pre-match cutoff]
    B --> C[M3 baseline]
    B --> D[M5 with promoted-team priors]
    E[Recorded Bet365 prices] --> F[Compare selections at identical prices]
    C --> F
    D --> F
    F --> G[Historical backtest]
    F --> H[Prospective paper ledger]
    H --> I[Weekly email and chat report]
    G --> J[Calibration and profitability diagnostics]
```

Historical simulations and prospective paper positions have separate records.
The weekly report uses M3 for P&L and M5 for agreement.

## How to interpret the results

M0 predicts league frequencies. M1 uses Elo. M2 models goals with independent
Poisson distributions. M3 adds recency weighting and a Dixon-Coles adjustment
for low scores. M4 through M7 explore season boundaries and promoted teams.

For each forecast, only results dated at least two calendar days earlier enter
the fitted model. Odds supply the market benchmark and blend. Lower log loss
and Brier score indicate better probabilities. Accuracy counts only the most
likely result and can improve even when the probability estimates get worse.

Across 918 games from 2023/24 through 2025/26, M3 recorded 0.9924 log loss
against 0.9620 for normalized Bet365 prices. M3 remains the default. The
promotion adjustment has yet to show a consistent improvement. The original
test period has now informed further research. Keep later fixtures separate
when comparing new models.

## Data and maintenance

- [Warehouse guide](docs/warehouse.md) covers optional live ingestion, required
  credentials, quota use and data-quality checks.
- [Table reference](docs/schema.md) describes the intended warehouse schema.
- [Experiment handoff](HANDOFF) records decisions, limitations and next steps.
- [Source checksums](docs/bundesliga.sha256) identify the original data snapshot.

Keep credentials, downloaded CSVs, database files and generated reports outside
version control. The historical prices lack verified capture times, so these
experiments cannot establish returns available exactly 24 hours before kickoff.

## Live paper trading and weekly email

[How the Monday P&L report works](docs/email.md) covers the two ChatGPT
tasks, the reporting cutoff, Gmail delivery, duplicate checks and recovery.
[Paper ledger setup](docs/paper.md) covers the 2026/27 simulation and the
optional SMTP transport. A checkout alone does not schedule runs or send mail.
