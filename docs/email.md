# How the Bundesliga P&L email works

Two ChatGPT scheduled tasks share a SQLite ledger. Python collects results
and prepares the report. The Monday task uses the connected Gmail account
to send it. The tasks, Gmail authorization and recipient live outside Git.
A fresh clone needs those configured separately. No task places real bets.

## Schedule and ownership

| Task in ChatGPT | UTC schedule | Action |
| --- | --- | --- |
| Bundesliga paper ledger | Tuesday–Sunday, 09:00 | Refresh results and capture eligible prices. Stay silent unless a failure needs attention. |
| Bundesliga weekly paper P&L | Monday, 09:00 | Perform the same refresh, post the summary in chat and send one report via Gmail. |

Monday's task also handles Monday's data collection. Both schedules were
active when checked on December 12, 2026. The first scheduled email is due
December 14. Manual Gmail sends have succeeded. The unattended run still
needs verification.

## Reporting flow

```mermaid
sequenceDiagram
    participant T as Scheduled task
    participant P as Python runner
    participant L as SQLite ledger
    participant G as Gmail
    T->>P: Refresh fixtures, prices and results
    P->>L: Store forecasts and settle completed matches
    L-->>P: Settlements and open positions
    P-->>T: Generate P&L and indicators
    opt Monday report
        T->>G: Check Sent for the reporting period
        alt No matching email
            T->>G: Send report once
            G-->>T: Confirm submission or report failure
        else Already sent
            T->>T: Skip duplicate
        end
    end
```

## Selection indicators

Each M3 position shows three measures. The weekly aggregate covers settled
M3 positions within the reporting window. Pending entries appear separately.

- **Expected value (EV)** is M3 probability times recorded decimal odds minus one.
  This estimates return per unit at entry. Realized P&L is reported separately.
- **Closing line value (CLV)** is entry odds divided by Bet365 closing odds
  for the same outcome minus one. The result feed supplies B365CH, B365CD
  or B365CA. A draw moving from 9.00 to 8.00 yields +12.50%. Missing closes
  stay unavailable and are excluded from the average. Later runs can fill them.
- **Agreement** counts M5 choosing the same positive-EV outcome using the
  same prices. An M5 pass or a different pick counts as disagreement. Missing
  M5 probabilities are excluded. M5 never changes the simulated M3 stake.

Both averages weight each available selection equally. Positive EV or CLV
does not guarantee a profit. Older positions without a saved M5 forecast
show N/A unless explicitly reconstructed from the original snapshot.

## What runs

Both tasks use the existing cloud workspace. From the repository root,
the configured refresh is equivalent to the following command.

```bash
cd /workspace/sports_betting
PYTHONPATH=/tmp/bllibs python -B -m src.paper /workspace/bl-paper/history /workspace/bl-paper
```

The history directory holds the eight [verified season CSVs](bundesliga.md).
The temporary Python library path can disappear. Restore dependencies using
the [setup instructions](../ReadMe.md#setup) if needed. Preserve the state
directory across runs. The refresh writes to the ledger even without email.

1. [src/paper.py](../src/paper.py) fetches Football-Data results and upcoming
   fixtures. It settles matching final scores and records eligible M3 paper
   positions under the [capture rules](paper.md). Each selection risks one
   simulated unit. The first recorded price for each home/away pair is kept.
2. The script commits the changes to `/workspace/bl-paper/paper.sqlite`,
   prints the report and overwrites `/workspace/bl-paper/preview.eml`.
   The preview contains no recipient and is regenerated daily. It is not
   proof that an email was sent.
3. The Monday task checks Gmail Sent for the configured recipient and the
   same weekly period. It should skip an existing weekly report. Otherwise
   it sends the summary once through Gmail to the authorized recipient only.
   Check Gmail's returned message ID or Sent entry before reporting success.
   A sent message does not guarantee inbox delivery.

## Which results count

The weekly window starts at the previous Monday 09:00 UTC inclusive and ends
at this Monday 09:00 UTC exclusive. The ledger uses the time the script
**records settlement**, regardless of the date the match was played.

For example, the December 14 report covers settlements from December 7 at
09:00 up to December 14 at 09:00. If the Monday refresh first records a
Sunday result at 09:01, it appears immediately in cumulative P&L and counts
toward the December 21 weekly figure. This can explain an empty weekly
summary even when the cumulative balance has changed.

The report includes settled wins and losses, net units, ROI, open exposure
and pending fixtures. A win earns decimal odds minus one unit. A loss costs
one unit. ROI equals net units divided by settled units staked. With no
settlements, ROI is unavailable. Passes and open positions contribute no
realized P&L.

Live tracking began December 12, 2026. Ad hoc requests for earlier weeks or
quarter-to-date results may use a separately labeled historical simulation.
State its data cutoff and keep its P&L out of the live ledger. The scheduled
task never substitutes a backtest for missing live data.

## Checking a run and recovering from errors

- **Missing report.** Inspect the Monday task's run history in ChatGPT,
  then Gmail Sent. Check the recipient and period, since an ad hoc update
  may mention the same dates. If submission is uncertain, verify before retrying.
- **Gmail unavailable or awaiting approval.** Post the report and the blocker
  in chat. Restore the connection or complete the required authorization,
  then check Sent again before retrying. Do not switch transports automatically.
- **Missing ledger, history or feed.** Report the failure. Never use
  `--init` to recover a missing ledger or describe a failed refresh as zero
  profit. Restore the existing state from a verified backup. Check the
  preview timestamp before using it because a failed run can leave an older copy.
- **Change delivery settings.** Edit the Monday task in ChatGPT to change
  the recipient or reporting instructions. Keep the address and credentials
  outside the repository. If changing the schedule, review the fixed Monday
  cutoff in `report()` and coordinate both schedules to maintain daily coverage.
  Pause both tasks at the end of 2026/27 before changing season or ledger.

## Optional SMTP and tests

The scheduled Gmail workflow runs **without** `--send`. That flag selects
[direct SMTP](paper.md) and uses a separate SQLite `reports` table to record
submitted weeks. Gmail does not populate that table. Enabling both paths
can send duplicates.

Run `python -m pytest -q tests/test_paper.py` for the local capture, settlement,
cutoff and mocked SMTP checks. These tests send no email and cannot verify
the scheduler, Gmail authorization or the availability of the cloud workspace.
