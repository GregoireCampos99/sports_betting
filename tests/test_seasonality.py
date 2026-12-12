
import numpy as np
import pandas as pd

from src.seasonality import annotate, predict, promoted_prior, CANDIDATES, PROBS


def sample():
    data = []
    for season, teams in [(2018, "AB"), (2019, "AC"), (2020, "AB")]:
        for i in range(4):
            data.append(dict(date=pd.Timestamp(season, 8, i+1), season=season,
                             HomeTeam=teams[0], AwayTeam=teams[1],
                             FTHG=2, FTAG=1, B365H=2., B365D=3., B365A=4.))
    return annotate(pd.DataFrame(data))


def test_returning_club_and_prior():
    df = sample()
    assert not df[df.season == 2018].prom_a.any()
    assert df[df.season == 2020].prom_a.all()
    assert promoted_prior(df[df.season == 2018]) == (1., 1.)
    df.loc[df.season == 2019, "FTAG"] = 0
    assert promoted_prior(df)[0] < 1


def test_seasonal_forecast_cutoff():
    df = sample()
    first = predict(df, 2020, 2020, CANDIDATES)
    # Scores from yesterday and today, and all prices, must not affect today's forecasts.
    df.loc[df.date >= "2020-08-03", "FTAG"] = 7
    df["B365D"] = 5.
    second = predict(df, 2020, 2020, CANDIDATES)
    mask = first.model != "Market"
    np.testing.assert_allclose(first.loc[mask, PROBS], second.loc[mask, PROBS])
    np.testing.assert_allclose(first[PROBS].sum(axis=1), 1)
