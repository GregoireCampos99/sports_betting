"""Historical, unit-stake evaluation. No live orders or API calls."""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.optimize import minimize_scalar

from .benchmark import daily_fits, load, ODDS
from .models.bundesliga import outcomes

KEY = ["date", "season", "HomeTeam", "AwayTeam"]
MARKETS = {
    "1X2": (["home", "draw", "away"], ODDS),
    "OU25": (["over", "under"], ["B365>2.5", "B365<2.5"]),
    "BTTS": (["yes", "no"], ["BTTS_Y", "BTTS_N"]),
}


def probabilities(grid):
    over = grid[np.indices(grid.shape).sum(axis=0) >= 3].sum()
    both = grid[1:, 1:].sum()
    return {"1X2": outcomes(grid), "OU25": [over, 1-over], "BTTS": [both, 1-both]}


def forecasts(df):
    rows = []
    for day, fits, h, a, cutoff, *_ in daily_fits(df, 2020, 2025, [365], include_m2=False):
        for j, match in day.iterrows():
            grid = fits["M3_365"](h[j], a[j], grid=True)
            x, y = match.FTHG, match.FTAG
            result = {"1X2": 1-int(np.sign(x-y)), "OU25": int(x+y < 3), "BTTS": int(min(x, y) == 0)}
            for market, probs in probabilities(grid).items():
                labels, columns = MARKETS[market]
                odds = match.reindex(columns).to_numpy(dtype=float)
                if not (np.isfinite(odds) & (odds > 1)).all():
                    odds[:] = np.nan
                fair = (1/odds) / (1/odds).sum()
                for k, label in enumerate(labels):
                    rows.append((*match[KEY], cutoff, market, label, int(k == result[market]),
                                 probs[k], odds[k], fair[k]))
    return pd.DataFrame(rows, columns=KEY + ["last_train_date", "market", "selection",
                                             "hit", "M3", "odds", "Market"])


def fit_blend(validation):
    """Fit one convex probability weight per market on validation only."""
    hits = validation.loc[validation.hit == 1].dropna(subset=["Market"])
    if hits.empty:
        return None

    def loss(w):
        return -np.log(w * hits.M3 + (1 - w) * hits.Market).mean()

    opt = minimize_scalar(loss, bounds=(0, 1), method="bounded")
    return min([0., opt.x, 1.], key=loss)


def calibration(frame):
    rows = []
    for (label, bucket), group in frame.groupby(["selection", (frame.p * 10).astype(int).clip(0, 9)]):
        n = len(group)
        rate = group.hit.mean()
        # Wilson score interval for the observed event rate.
        z = 1.96
        center = (rate + z*z/(2*n)) / (1 + z*z/n)
        margin = z * np.sqrt(rate*(1-rate)/n + z*z/(4*n*n)) / (1 + z*z/n)
        rows.append(dict(selection=label, lower=bucket/10, upper=(bucket+1)/10,
                         n=n, predicted=group.p.mean(), observed=rate,
                         ci_low=center-margin, ci_high=center+margin))
    return rows


def select(frame, threshold):
    priced = frame.dropna(subset=["odds"]).copy()
    priced["ev"] = priced.p * priced.odds - 1
    picks = priced.loc[priced.ev > threshold].sort_values("ev", ascending=False)
    picks = picks.drop_duplicates(KEY + ["market"]).sort_values(KEY)
    picks["profit"] = picks.odds * picks.hit - 1
    return picks


def performance(picks):
    n = len(picks)
    if not n:
        return dict(bets=0, profit=0., max_drawdown=0., roi=np.nan, ci_low=np.nan, ci_high=np.nan)
    # Same-day matches settle together, so arbitrary row order cannot change drawdown.
    equity = np.r_[0., picks.groupby("date").profit.sum().cumsum()]
    weeks = picks.groupby(picks.date.dt.to_period("W")).profit.agg(["sum", "size"])
    indices = np.random.default_rng(42).integers(len(weeks), size=(5000, len(weeks)))
    samples = weeks["sum"].to_numpy()[indices].sum(1) / weeks["size"].to_numpy()[indices].sum(1)
    lo, hi = np.quantile(samples, [.025, .975]) if len(weeks) > 1 else (np.nan, np.nan)
    return dict(bets=n, profit=equity[-1], roi=equity[-1]/n, ci_low=lo, ci_high=hi,
                max_drawdown=(np.maximum.accumulate(equity)-equity).max())


def evaluate(data, output):
    summaries, bins, returns, ledger = [], [], [], []
    for market, group in data.groupby("market"):
        weight = fit_blend(group[group.season < 2023])
        test = group[group.season >= 2023].copy()
        models = ["M3"]
        if weight is not None:
            test["Blend"] = weight*test.M3 + (1-weight)*test.Market
            models.extend(["Market", "Blend"])
        if "Squad" in test and test.Squad.notna().any():
            models.extend(["Squad", "MatchedM3"])
            test["MatchedM3"] = test.M3.where(test.Squad.notna())
        for name in models:
            f = test.dropna(subset=[name]).copy()
            if f.empty:
                continue
            f["p"] = f[name]
            tag = dict(market=market, model=name)
            bins.extend({**tag, **row} for row in calibration(f))
            for period, block in [("all", f), *f.groupby("season")]:
                hits = block[block.hit == 1]
                summaries.append(dict(**tag, period=period, matches=len(hits),
                                      weight=weight if name == "Blend" else np.nan,
                                      log_loss=-np.log(hits.p).mean(),
                                      brier=((block.p-block.hit)**2).sum()/len(hits)))
                if name == "Market" or block.odds.isna().all():
                    continue
                for threshold in [0., .05, .10]:
                    bets = select(block, threshold)
                    returns.append(dict(**tag, period=period, threshold=threshold, **performance(bets)))
                    if period == "all" and threshold == 0:
                        ledger.append(bets.assign(model=name))
    output.mkdir(parents=True, exist_ok=False)
    tables = dict(scores=pd.DataFrame(summaries), calibration=pd.DataFrame(bins),
                  returns=pd.DataFrame(returns), ledger=pd.concat(ledger) if ledger else pd.DataFrame(),
                  forecasts=data)
    if ledger and not tables["ledger"].empty:
        bets = tables["ledger"]
        buckets = pd.cut(bets.odds, [1, 2, 3, 4, 6, 10, np.inf])
        tables["selected_calibration"] = bets.groupby(
            ["market", "model", buckets], observed=True
        ).agg(n=("hit", "size"), predicted=("p", "mean"), observed=("hit", "mean"),
              market_probability=("Market", "mean"), roi=("profit", "mean")).reset_index()
    for name, table in tables.items():
        table.to_csv(output / f"{name}.csv", index=False)
    print(tables["scores"].query("period == 'all'").to_string(index=False))
    if returns:
        print(tables["returns"].query("period == 'all'").to_string(index=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--warehouse", type=Path)
    parser.add_argument("--teams", type=Path)
    args = parser.parse_args()
    if bool(args.teams) != bool(args.warehouse):
        parser.error("Supply --warehouse and --teams together")
    data = forecasts(load(args.folder))
    if args.warehouse:
        from .squads import add_squads
        data = add_squads(data, args.warehouse, args.teams)
    evaluate(data, args.output)


if __name__ == "__main__":
    main()
