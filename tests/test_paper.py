from datetime import datetime, timezone, timedelta
from email.message import EmailMessage
import sqlite3
from unittest.mock import patch
import pandas as pd
from src.paper import initialize, capture, settle, report, deliver


def test_live_cutoff_first_snapshot_and_settlement():
    db = sqlite3.connect(":memory:")
    initialize(db)
    now = datetime(2026, 12, 12, 14, tzinfo=timezone.utc)
    kick = now + timedelta(hours=25)
    old = pd.DataFrame([dict(date=pd.Timestamp("2026-12-06"), HomeTeam="A", AwayTeam="B",
                             FTHG=2, FTAG=1)])
    games = pd.DataFrame([dict(date=pd.Timestamp("2026-12-13"), kickoff=kick, HomeTeam="A",
                               AwayTeam="B", B365H=10., B365D=1.01, B365A=1.01)])
    capture(db, old, games, now + timedelta(hours=2))
    assert db.execute("SELECT count(*) FROM paper").fetchone()[0] == 0
    capture(db, old, games, now)
    capture(db, old, games.assign(B365H=20.), now)
    results = games.assign(FTHG=2, FTAG=0, FTR="H")
    settle(db, results, now)
    assert "1 open units" in report(db, now)[0]
    monday = datetime(2026, 12, 14, 9, tzinfo=timezone.utc)
    settle(db, results, monday - timedelta(hours=1))
    settle(db, results.assign(FTHG=0, FTAG=2, FTR="A"), monday)
    assert db.execute("SELECT profit FROM paper").fetchall() == [(9.,)]
    assert report(db, monday)[0].count("+9.00 units") == 2


def test_mail_once(monkeypatch):
    for key in ("SMTP_HOST", "SMTP_FROM", "SMTP_USER", "SMTP_PASSWORD", "PNL_TO"):
        monkeypatch.setenv(key, "test@example.invalid")
    db = sqlite3.connect(":memory:")
    with patch("src.paper.smtplib.SMTP_SSL") as smtp:
        for _ in range(2):
            deliver(db, EmailMessage(), "2026-12-14")
        smtp.return_value.__enter__.return_value.send_message.assert_called_once()


def test_indicators_and_missing_data():
    from src.indicators import measure, summary
    item = measure(1, [.79, .13, .08], [1.14, 9., 13.], 8., [.835, .107, .058])
    assert item.describe() == "M3 EV +17.00% | CLV +12.50% | M5 agrees no"
    missing = measure(1, [.79, .13, .08], [1.14, 9., 13.], None, None)
    assert "CLV N/A" in missing.describe()
    assert "1 of 2 priced" in summary([item, missing])
    assert "agreement 0/1" in summary([item, missing])


def test_late_closing_price():
    from src.paper import migrate
    db = sqlite3.connect(":memory:")
    initialize(db)
    kick = datetime(2026, 12, 13, 13, tzinfo=timezone.utc)
    db.execute("""INSERT INTO paper(home,away,kickoff,pick,ph,pd,pa,oh,od,oa)
                  VALUES ('A','B',?,1,.79,.13,.08,1.14,9,13)""", (kick.isoformat(),))
    migrate(db)
    db.execute("UPDATE paper SET m5h=.79,m5d=.13,m5a=.08")
    results = pd.DataFrame([dict(HomeTeam="A", AwayTeam="B", kickoff=kick,
                                 FTHG=1, FTAG=0, FTR="H")])
    then = kick + timedelta(hours=5)
    monday = datetime(2026, 12, 14, 9, tzinfo=timezone.utc)
    settle(db, results, then)
    assert "Mean CLV N/A" in report(db, monday)[0]
    settle(db, results.assign(B365CD=8.), monday)
    settle(db, results.assign(B365CD=7.), monday)
    body = report(db, monday)[0]
    assert "Mean CLV +12.50%" in body and "agreement 1/1" in body
    assert "P&L -1.00" in body
