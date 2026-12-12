"""Optional 1X2 adjustment from point-in-time player ratings and absence reports."""
import duckdb
import numpy as np
import pandas as pd
from scipy.optimize import minimize
from scipy.special import softmax

MATCH = ["date", "HomeTeam", "AwayTeam"]
FEATURES = ["rating_gap", "absence_gap"]


def features(con, teams):
    """Require dated prior player rows and evidence of injury coverage for both sides."""
    if teams.team_id.duplicated().any() or teams.name.duplicated().any() or teams.isna().any().any():
        raise ValueError("Expected a one-to-one team_id,name mapping")
    frame = con.execute("""
        WITH sides AS (
            SELECT fixture_id, date_utc, home_team_id AS team_id, 'home' AS side
            FROM fact_fixtures WHERE league_id=78
            UNION ALL
            SELECT fixture_id, date_utc, away_team_id, 'away'
            FROM fact_fixtures WHERE league_id=78
        ), previous AS (
            SELECT s.fixture_id, s.team_id, p.player_id, p.minutes,
                   TRY_CAST(p.rating AS DOUBLE) AS rating
            FROM sides s
            JOIN fact_player_stats_match p ON p.team_id=s.team_id AND p.league_id=78
            JOIN fact_fixtures f ON f.fixture_id=p.fixture_id AND f.league_id=78
            WHERE f.date_utc BETWEEN s.date_utc - INTERVAL '120 days'
                                 AND s.date_utc - INTERVAL '27 hours'
              AND f.status_short='FT' AND p.minutes > 0
              AND p.updated_ts <= s.date_utc - INTERVAL '24 hours'
              AND TRY_CAST(p.rating AS DOUBLE) BETWEEN 0 AND 10
        ), reports AS (
            SELECT s.fixture_id, s.team_id, r.player_id, lower(trim(r.status)) AS status
            FROM sides s JOIN fact_injuries r USING (fixture_id, team_id)
            WHERE r.league_id=78 AND r.updated_ts <= s.date_utc - INTERVAL '24 hours'
            QUALIFY row_number() OVER (
                PARTITION BY s.fixture_id, s.team_id, r.player_id ORDER BY r.updated_ts DESC
            )=1
        ), coverage AS (
            SELECT DISTINCT fixture_id, team_id FROM reports
            WHERE status IN ('missing fixture', 'questionable', 'out', 'injured', 'available')
        )
        SELECT s.fixture_id, CAST(s.date_utc AS DATE) AS date, s.side, s.team_id,
               sum(p.rating*p.minutes)/sum(p.minutes) AS strength,
               sum(CASE WHEN r.status IN ('missing fixture','out','injured')
                        THEN p.minutes ELSE 0 END)/sum(p.minutes) AS absence
        FROM sides s JOIN previous p USING (fixture_id, team_id)
        JOIN coverage c USING (fixture_id, team_id)
        LEFT JOIN reports r USING (fixture_id, team_id, player_id)
        GROUP BY ALL HAVING count(DISTINCT p.player_id)>=11
    """).df()
    frame["name"] = frame.team_id.map(teams.set_index("team_id").name)
    home = frame[frame.side == "home"].dropna()
    away = frame[frame.side == "away"].dropna()
    pairs = home.merge(away, on=["date", "fixture_id"], suffixes=("_h", "_a"))
    pairs["rating_gap"] = pairs.strength_h - pairs.strength_a
    pairs["absence_gap"] = pairs.absence_a - pairs.absence_h
    return pairs.rename(columns={"name_h": "HomeTeam", "name_a": "AwayTeam"})[MATCH + FEATURES]


def adjust(data, gaps):
    """Fit regularized log-odds offsets on validation, preserving the original baseline."""
    rows = data[data.market == "1X2"].merge(gaps, on=MATCH, validate="many_to_one")
    order = ["home", "draw", "away"]
    wide = rows.pivot(index=MATCH, columns="selection", values="M3")[order]
    y = rows.pivot(index=MATCH, columns="selection", values="hit")[order].to_numpy()
    info = rows.drop_duplicates(MATCH).set_index(MATCH).loc[wide.index]
    train = info.season.to_numpy() < 2023
    if train.sum() < 100 or train.all():
        raise ValueError("Need 100 covered validation fixtures and covered test fixtures")
    x = info[FEATURES].to_numpy()
    x = x / np.maximum(x[train].std(axis=0), .01)
    logp = np.log(wide.to_numpy())

    def shifted(beta):
        return softmax(logp + np.outer(x @ beta, [1, 0, -1]), axis=1)

    def loss(beta):
        return -np.sum(y[train] * np.log(shifted(beta)[train])) + 5 * beta @ beta

    fit = minimize(loss, np.zeros(2), bounds=[(-1, 1)] * 2)
    if not fit.success:
        raise ValueError(fit.message)
    print("Squad validation/test counts", train.sum(), (~train).sum(), "coefficients", fit.x)
    wide.loc[:, :] = shifted(fit.x)
    preds = wide.reset_index().melt(MATCH, var_name="selection", value_name="Squad")
    return data.merge(preds, how="left", on=MATCH + ["selection"], validate="many_to_one")


def add_squads(data, warehouse, mapping):
    with duckdb.connect(str(warehouse), read_only=True) as con:
        gaps = features(con, pd.read_csv(mapping))
    if gaps.empty:
        raise ValueError("No paired pre-match player and injury coverage")
    return adjust(data, gaps)
