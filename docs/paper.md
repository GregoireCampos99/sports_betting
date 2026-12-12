# Bundesliga prospective paper test

See [weekly email operations](email.md) for the active Gmail workflow. The
SMTP instructions below apply only to a separately configured deployment.
Run from the repository root with the Python dependencies in pyproject.toml
and IANA timezone data. Use the eight verified CSVs in [the benchmark](bundesliga.md).
Keep state in a private persistent directory outside Git. Never initialize a new
database over a missing production mount.

```bash
# Only for a brand new trial
python -m src.paper "$data" "$state" --init
# Subsequent runs
python -m src.paper "$data" "$state"
```

The 2026/27 trial uses Football-Data fixtures.csv and mmz4281/2627/D1.csv.
Times are interpreted as Europe/London. It records the first observed complete
Bet365 1X2 quote 24 to 48 hours before kickoff for clubs known to the model.
Daily polling may miss fixtures. Public quotes may be stale or unavailable
at execution. The script submits no bets. It records M3 probabilities and the
largest positive model EV at one simulated unit per match, or a pass.
The unique home/away pairing applies to a single Bundesliga season only.

Back up paper.sqlite between runs. Settlement requires matching teams and
kickoff, a completed score and consistent result code. Review postponed or
unmatched fixtures manually. Weekly reports count settlements recorded between
Monday 09:00 UTC cutoffs. Late postings roll into the next week. Cumulative
figures include all settled results. The preview.eml file has no recipient.

For optional email configure SMTP_HOST, SMTP_USER, SMTP_PASSWORD, SMTP_FROM
and PNL_TO through a secret manager. Use a single authorized recipient.
On Monday at or after 09:00 UTC add --send to the regular command. SMTP uses
implicit TLS on port 465. A successful submission records the week to avoid
repeat sends. SMTP acceptance cannot guarantee inbox delivery. Keep the ledger
and credentials out of source control. Stop the trial after the 2026/27 season.
