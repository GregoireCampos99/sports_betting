"""Prospective Bundesliga paper ledger. Never connects to a betting account."""
import argparse
from datetime import datetime, timezone, timedelta
from email.message import EmailMessage
from io import BytesIO
import os
from pathlib import Path
import smtplib
import sqlite3
import ssl

import numpy as np
import pandas as pd
import requests

from .benchmark import load, ODDS
from .models.bundesliga import fit_rates
from .indicators import SIDES, choose, measure, summary
from .seasonality import annotate, promoted_prior

BASE = "https://www.football-data.co.uk/"


def fetch(path):
    response = requests.get(BASE + path, timeout=30)
    response.raise_for_status()
    df = pd.read_csv(BytesIO(response.content), encoding="utf-8-sig")
    df = df[df.Div == "D1"].copy()
    df["date"] = pd.to_datetime(df.Date, format="%d/%m/%Y")
    df["kickoff"] = pd.to_datetime(df.Date + " " + df.Time, format="%d/%m/%Y %H:%M").dt.tz_localize(
        "Europe/London").dt.tz_convert("UTC")
    return df


def initialize(db):
    db.execute("""CREATE TABLE IF NOT EXISTS paper(
        home TEXT, away TEXT, kickoff TEXT, captured TEXT, trained TEXT,
        ph REAL, pd REAL, pa REAL, oh REAL, od REAL, oa REAL,
        pick INTEGER, settled TEXT, profit REAL, score TEXT,
        PRIMARY KEY(home,away))""")


def migrate(db):
    """Preserve existing selections and leave unrecorded values unknown."""
    columns = {r[1] for r in db.execute("PRAGMA table_info(paper)")}
    if "replayed" not in columns:
        db.execute("ALTER TABLE paper ADD COLUMN replayed INTEGER DEFAULT 0")
    for name in ("m5h", "m5d", "m5a", "closing"):
        if name not in columns:
            db.execute(f"ALTER TABLE paper ADD COLUMN {name} REAL")


def challenger(past, names, inputs, home, away):
    if "season" not in past or not (past.season == 2025).any():
        return None
    prior = past[past.season < 2026]
    last = prior[prior.season == 2025]
    entrants = ~names.isin(last[["HomeTeam", "AwayTeam"]].values.ravel())
    entrants &= names.isin(past.loc[past.season == 2026, ["HomeTeam", "AwayTeam"]].values.ravel())
    strength = tuple(np.where(entrants, v, 1.) for v in promoted_prior(annotate(prior)))
    return fit_rates(inputs, len(names), 365, prior_strength=strength)(home, away)


def capture(db, history, fixtures, now):
    migrate(db)
    for _, row in fixtures.iterrows():
        kick = row.kickoff
        if pd.isna(kick) or not timedelta(hours=24) <= kick-now < timedelta(hours=48):
            continue
        if not 2026 <= kick.year <= 2027 or not (8 <= kick.month if kick.year == 2026 else kick.month <= 6):
            continue
        odds = row[ODDS].to_numpy(float)
        if not np.all(np.isfinite(odds) & (odds > 1)):
            continue
        past = history[history.date < row.date - pd.Timedelta(days=1)]
        names = pd.Index(pd.unique(pd.concat([past.HomeTeam, past.AwayTeam])))
        if row.HomeTeam not in names or row.AwayTeam not in names:
            continue
        h, a = names.get_indexer(past.HomeTeam), names.get_indexer(past.AwayTeam)
        age = (row.date - past.date).dt.days.to_numpy()
        inputs = h, a, past.FTHG.to_numpy(), past.FTAG.to_numpy(), age
        home, away = names.get_loc(row.HomeTeam), names.get_loc(row.AwayTeam)
        p = fit_rates(inputs, len(names), 365)(home, away)
        pick = choose(p, odds)
        m5 = challenger(past, names, inputs, home, away)
        if m5 is None:
            m5 = (None, None, None)
        db.execute("""INSERT INTO paper(home,away,kickoff,captured,trained,ph,pd,pa,
                      oh,od,oa,pick,m5h,m5d,m5a) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                      ON CONFLICT(home,away) DO NOTHING""",
                   (row.HomeTeam, row.AwayTeam, kick.isoformat(), now.isoformat(),
                    past.date.max().date().isoformat(), *p, *odds, pick, *m5))


def settle(db, results, now):
    migrate(db)
    for row in results.itertuples():
        if pd.isna(row.kickoff) or row.kickoff + timedelta(hours=2) > now:
            continue
        if not all(pd.notna(v) and v >= 0 and float(v).is_integer() for v in (row.FTHG, row.FTAG)):
            continue
        result = 1-int(np.sign(row.FTHG-row.FTAG))
        if row.FTR != "HDA"[result]:
            continue
        prices = [getattr(row, "B365C" + side, None) for side in "HDA"]
        prices = [float(v) if pd.notna(v) and np.isfinite(v) and v > 1 else None for v in prices]
        db.execute("""UPDATE paper SET closing=CASE pick WHEN 0 THEN ? WHEN 1 THEN ? WHEN 2 THEN ? END
                      WHERE home=? AND away=? AND kickoff=? AND closing IS NULL""",
                   (*prices, row.HomeTeam, row.AwayTeam, row.kickoff.isoformat()))
        db.execute("""UPDATE paper SET settled=?, score=?,
                   profit=CASE WHEN pick IS NULL THEN NULL WHEN pick != ? THEN -1
                   WHEN pick=0 THEN oh-1 WHEN pick=1 THEN od-1 ELSE oa-1 END
                   WHERE home=? AND away=? AND kickoff=? AND settled IS NULL""",
                   (now.isoformat(), f"{int(row.FTHG)}-{int(row.FTAG)}", result,
                    row.HomeTeam, row.AwayTeam, row.kickoff.isoformat()))


def report(db, now):
    end = now.replace(hour=9, minute=0, second=0, microsecond=0) - timedelta(days=now.weekday())
    if end > now:
        end -= timedelta(days=7)
    start = end - timedelta(days=7)
    lines = ["Bundesliga | M3 paper trading | 2026/27", f"As of {now:%Y-%m-%d %H:%M} UTC",
             "Simulated 1-unit stakes. No real wagers.", ""]
    for label, condition, args in [
        (f"Week {start:%Y-%m-%d} to {end:%Y-%m-%d} (09:00 UTC, end excluded)",
         "settled >= ? AND settled < ?", (start.isoformat(), end.isoformat())),
        ("Season to date", "settled IS NOT NULL", ())]:
        profits = [r[0] for r in db.execute(
            "SELECT profit FROM paper WHERE pick IS NOT NULL AND " + condition, args)]
        n = len(profits)
        wins = sum(p > 0 for p in profits)
        roi = f"{sum(profits)/n:+.1%}" if n else "N/A"
        lines += [label, f"{n} settled | {wins} wins | {n-wins} losses | P&L {sum(profits):+.2f} units | ROI {roi}"]
    count, pending, passed = db.execute("""SELECT count(*),count(*) FILTER
        (WHERE pick IS NOT NULL AND settled IS NULL),count(*) FILTER (WHERE pick IS NULL) FROM paper""").fetchone()
    lines += ["", f"{count} fixtures recorded | {pending} open units | {passed} passes",
              "P&L uses settlement time. Pending positions are excluded.",
              "Settled this week and still open:"]
    weekly = []
    for home, away, kick, pick, score, profit, close, replayed, *values in db.execute("""
            SELECT home,away,kickoff,pick,score,profit,closing,replayed,ph,pd,pa,oh,od,oa,m5h,m5d,m5a
            FROM paper WHERE pick IS NOT NULL AND (settled IS NULL OR (settled>=? AND settled<?))
            ORDER BY kickoff""", (start.isoformat(), end.isoformat())):
        p, odds, m5 = values[:3], values[3:6], values[6:]
        item = measure(pick, p, odds, close, None if None in m5 else m5)
        if profit is not None:
            weekly.append(item)
        status = f"{score} {profit:+.2f}u" if score else "pending"
        lines.append(f"{kick[:10]} {home} v {away} | {SIDES[pick]} @ {odds[pick]:.2f} | {status}")
        lines.append(item.describe() + (" (M5 reconstructed)" if replayed else ""))
    lines += ["", "Weekly settled selections", summary(weekly)]
    return "\n".join(lines), end.date().isoformat()


def deliver(db, message, week):
    db.execute("CREATE TABLE IF NOT EXISTS reports(week TEXT PRIMARY KEY)")
    if db.execute("SELECT 1 FROM reports WHERE week=?", (week,)).fetchone():
        return
    message["To"] = os.environ["PNL_TO"]
    message["From"] = os.environ["SMTP_FROM"]
    with smtplib.SMTP_SSL(os.environ["SMTP_HOST"], 465, timeout=30,
                          context=ssl.create_default_context()) as smtp:
        smtp.login(os.environ["SMTP_USER"], os.environ["SMTP_PASSWORD"])
        smtp.send_message(message)
    db.execute("INSERT INTO reports VALUES (?)", (week,))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("history", type=Path)
    parser.add_argument("state", type=Path)
    parser.add_argument("--init", action="store_true")
    parser.add_argument("--send", action="store_true")
    args = parser.parse_args()
    args.state.mkdir(parents=True, exist_ok=True)
    path = args.state / "paper.sqlite"
    if path.exists() == args.init:
        parser.error("Use --init only for the first run. Check the ledger path.")
    history = load(args.history)
    results = fetch("mmz4281/2627/D1.csv")
    results["season"] = 2026
    fixtures = fetch("fixtures.csv")
    now = datetime.now(timezone.utc)
    if results.empty or results.duplicated(["HomeTeam", "AwayTeam"]).any():
        raise ValueError("Missing or duplicate results")
    completed = results.dropna(subset=["FTHG", "FTAG", "FTR"])
    completed = completed[completed.kickoff + timedelta(hours=2) <= now]
    with sqlite3.connect(path) as db:
        db.execute("BEGIN IMMEDIATE")
        if args.init:
            initialize(db)
        settle(db, completed, now)
        capture(db, pd.concat([history, completed], ignore_index=True), fixtures, now)
        db.commit()
        body, week = report(db, now)
        print(body)
        msg = EmailMessage()
        msg["Subject"] = f"Bundesliga paper P&L | week ending {week}"
        msg.set_content(body)
        (args.state / "preview.eml").write_bytes(msg.as_bytes())
        if args.send:
            if now.weekday() != 0 or now.hour < 9:
                parser.error("Send reports only on Monday from 09:00 UTC")
            db.execute("BEGIN IMMEDIATE")
            deliver(db, msg, week)


if __name__ == "__main__":
    main()
