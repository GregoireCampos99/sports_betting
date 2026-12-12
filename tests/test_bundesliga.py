import numpy as np
import pandas as pd
import pytest

from src.benchmark import PROBS, metrics, walk_forward
from src.models.bundesliga import outcomes, score_matrix
from src.ingest import loaders


def test_correction_preserves_marginals_and_boosts_draws():
    base = score_matrix(1.7, 1.1)
    corrected = score_matrix(1.7, 1.1, -.08)
    for axis in (0, 1):
        np.testing.assert_allclose(base.sum(axis), corrected.sum(axis))
    assert corrected.trace() > base.trace()
    p = outcomes(corrected)
    assert p.sum() == pytest.approx(1)
    assert p[0] > p[2]


def test_no_recent_scores_or_prices_in_models():
    df = pd.DataFrame(dict(date=pd.to_datetime(["2023-06-01", "2023-08-01",
                                               "2023-08-02", "2023-08-02"]),
                           season=[2022, 2023, 2023, 2023],
                           HomeTeam=list("ABAC"), AwayTeam=list("BDBD"),
                           FTHG=[2, 0, 1, 2], FTAG=[1, 3, 0, 2],
                           B365H=2., B365D=3., B365A=4.))
    orig = walk_forward(df, 2023, 2023, [365])
    df.loc[1:, "FTAG"] = 7
    df["B365H"] = 5.
    changed = walk_forward(df, 2023, 2023, [365])
    mask = orig.model != "Bet365"
    np.testing.assert_allclose(orig.loc[mask, PROBS], changed.loc[mask, PROBS])
    assert not orig.loc[~mask, PROBS].equals(changed.loc[~mask, PROBS])
    assert (orig.last_train_date == df.date[0]).all()
    assert np.isfinite(metrics(orig)).all().all()
    np.testing.assert_allclose(orig[PROBS].sum(axis=1), 1)


def test_ingestion_labels_requested_league(monkeypatch):
    event = dict(id="1", sport_key="soccer_epl", home_team="A", away_team="B",
                 commence_time="2025-02-01T15:00:00Z",
                 bookmakers=[dict(title="Test", markets=[dict(key="h2h", outcomes=[])])])
    monkeypatch.setattr(loaders, "fetch_h2h", lambda sport_key: [event])

    class FakeDB:
        def insert_df(self, table, frame):
            assert frame.league_key.tolist() == ["soccer_epl"]
            return len(frame)

    monkeypatch.setattr(loaders, "DB", FakeDB)
    assert loaders.ingest_odds_snapshot("soccer_epl") == {"odds_rows": 1}
