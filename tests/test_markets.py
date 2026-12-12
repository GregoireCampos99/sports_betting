import duckdb
import numpy as np
import pandas as pd
import pytest

from src.markets import calibration, fit_blend, performance, probabilities, select
from src.squads import features, adjust


def test_score_aggregation():
    grid = np.zeros((4, 4))
    grid[1, 1], grid[3, 0], grid[1, 2] = .3, .2, .5
    p = probabilities(grid)
    np.testing.assert_allclose(p["OU25"], [.7, .3])
    np.testing.assert_allclose(p["BTTS"], [.8, .2])
    np.testing.assert_allclose(p["1X2"], [.2, .3, .5])


def test_one_pick_per_fixture_and_missing_prices():
    f = pd.DataFrame(dict(date=pd.to_datetime(["2025-01-01"] * 4), season=2024,
                          HomeTeam=["A", "A", "C", "D"], AwayTeam="B", market="1X2",
                          odds=[3., 4., np.nan, 2.], p=[.4, .35, .8, .5], hit=[0, 1, 0, 0]))
    picks = select(f, 0)
    assert list(picks.profit) == [3.]
    assert select(f, .5).empty
    assert np.isnan(performance(select(f, .5))["roi"])


def test_drawdown_and_cluster_bootstrap():
    f = pd.DataFrame(dict(date=pd.to_datetime(["2025-01-01", "2025-01-01", "2025-01-15"]),
                          profit=[-1, 2, -1]))
    r = performance(f)
    assert r["max_drawdown"] == 1 and r["roi"] == 0
    assert r["ci_low"] == -1 and r["ci_high"] == .5


def test_blend_endpoints_and_bins():
    f = pd.DataFrame(dict(hit=[1, 1], M3=[.6, .7], Market=[.7, .9],
                          selection="home", p=[.5, .55]))
    assert fit_blend(f) == 0
    assert fit_blend(f.assign(Market=np.nan)) is None
    row, = calibration(f)
    assert row["n"] == 2 and row["lower"] == .5 and row["observed"] == 1


def test_point_in_time_squads():
    with duckdb.connect() as con:
        con.execute("""
        CREATE TABLE fact_fixtures AS SELECT * FROM (VALUES
          (1,78,TIMESTAMP '2024-01-01',1,2,'FT'),
          (2,78,TIMESTAMP '2024-01-20',1,2,'FT')
        ) f(fixture_id,league_id,date_utc,home_team_id,away_team_id,status_short);
        CREATE TABLE fact_player_stats_match AS
        SELECT 1 fixture_id, 78 league_id, t team_id, p player_id, 90 AS minutes,
               8-t rating, TIMESTAMP '2024-01-02' updated_ts
        FROM range(1,3) teams(t), range(11) players(p);
        CREATE TABLE fact_injuries AS SELECT * FROM (VALUES
          (2,78,1,0,'Missing Fixture',TIMESTAMP '2024-01-18'),
          (2,78,1,0,'Available',TIMESTAMP '2024-01-19 01:00'),
          (2,78,2,0,'Questionable',TIMESTAMP '2024-01-18')
        ) r(fixture_id,league_id,team_id,player_id,status,updated_ts);
        """)
        teams = pd.DataFrame(dict(team_id=[1, 2], name=["A", "B"]))
        row, = features(con, teams).to_dict("records")
        assert row["absence_gap"] == pytest.approx(-1/11)
        assert row["rating_gap"] == 1
        con.execute("UPDATE fact_player_stats_match SET updated_ts='2024-01-20'")
        assert features(con, teams).empty


def test_squad_offset_does_not_train_on_test_outcomes():
    gaps = pd.DataFrame(dict(date=pd.date_range("2022-01-01", periods=101),
                             HomeTeam="A", AwayTeam="B", rating_gap=np.arange(101)/100,
                             absence_gap=0.))
    data = gaps[["date", "HomeTeam", "AwayTeam"]].assign(season=[2022]*100+[2023])
    data = data.merge(pd.DataFrame(dict(selection=["home", "draw", "away"],
                                        hit=[1, 0, 0], M3=[.4, .3, .3])), how="cross")
    data["market"] = "1X2"
    first = adjust(data, gaps)
    data.loc[data.season == 2023, "hit"] = [0, 0, 1]
    second = adjust(data, gaps)
    np.testing.assert_allclose(first.Squad, second.Squad)
    np.testing.assert_allclose(first.groupby("date").Squad.sum(), 1)
