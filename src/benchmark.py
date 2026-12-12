"""Reproduce the Bundesliga walk-forward experiment on Football-Data D1 CSVs."""
import argparse
from pathlib import Path
import numpy as np
import pandas as pd

from .models.bundesliga import elo, update_elo, fit_rates

ODDS = ["B365H", "B365D", "B365A"]
PROBS = ["home", "draw", "away"]


def load(folder):
    seasons = []
    for year in range(2018, 2026):
        path = folder / f"{year % 100}{year % 100 + 1}.csv"
        df = pd.read_csv(path, encoding="utf-8-sig")
        df["date"] = pd.to_datetime(df.Date, format="%d/%m/%Y")
        df["season"] = year
        pairs = df[["HomeTeam", "AwayTeam"]]
        goals = df[["FTHG", "FTAG"]]
        if (len(df) != 306 or pairs.duplicated().any() or pairs.isna().any().any()
                or (df.HomeTeam == df.AwayTeam).any() or not df.Div.eq("D1").all()
                or not df.date.between(f"{year}-07-01", f"{year+1}-06-30").all()
                or not ((goals >= 0) & (goals % 1 == 0)).all().all()
                or not (df[ODDS] > 1).all().all() or not np.isfinite(df[ODDS]).all().all()):
            raise ValueError(f"Invalid or incomplete data in {path}")
        seasons.append(df)
    return pd.concat(seasons).sort_values("date", kind="stable").reset_index(drop=True)


def daily_fits(df, start, stop, half_lives, *, include_m2=True):
    """Use only scores dated at least two calendar days before each match."""
    df = df.reset_index(drop=True)
    dates = df.date.to_numpy(dtype="datetime64[D]").astype(int)
    if (np.diff(dates) < 0).any():
        raise ValueError("Sort fixtures chronologically")
    names = pd.Index(pd.unique(pd.concat([df.HomeTeam, df.AwayTeam])))
    h, a = names.get_indexer(df.HomeTeam), names.get_indexer(df.AwayTeam)
    x, y = df.FTHG.to_numpy(), df.FTAG.to_numpy()
    result = 1 - np.sign(x - y).astype(int)
    ratings = np.zeros(len(names))
    cursor = 0
    for _, day in df[df.season.between(start, stop)].groupby("date"):
        i = day.index[0]
        end = dates.searchsorted(dates[i] - 1)
        if not end:
            raise ValueError("Missing warm-up history")
        for k in range(cursor, end):
            update_elo(ratings, h[k], a[k], result[k])
        cursor = end
        counts = np.bincount(result[:end], minlength=3) + 1
        history = h[:end], a[:end], x[:end], y[:end], dates[i] - dates[:end]
        fits = {"M2": fit_rates(history, len(names))} if include_m2 else {}
        for days in half_lives:
            fits[f"M3_{days}"] = fit_rates(history, len(names), days)
        yield day, fits, h, a, df.date.iloc[end-1], counts / counts.sum(), ratings.copy()


def walk_forward(df, start, stop, half_lives):
    rows = []
    for day, fits, h, a, cutoff, baseline, ratings in daily_fits(df, start, stop, half_lives):
        for j, match in day.iterrows():
            odds = match[ODDS].to_numpy(dtype=float)
            predictions = {"M0": baseline, "M1": elo(ratings, h[j], a[j]),
                           "Bet365": (1 / odds) / (1 / odds).sum()}
            for name, predict in fits.items():
                predictions[name] = predict(h[j], a[j])
            for name, p in predictions.items():
                rows.append((match.date, match.season, match.HomeTeam, match.AwayTeam,
                             cutoff, name, 1 - int(np.sign(match.FTHG - match.FTAG)), *p))
    return pd.DataFrame(rows, columns=["date", "season", "HomeTeam", "AwayTeam",
                                      "last_train_date", "model", "result", *PROBS])


def metrics(frame):
    p = frame[PROBS].to_numpy()
    actual = frame.result.to_numpy()
    scores = frame.assign(log_loss=-np.log(p[np.arange(len(p)), actual]),
                          brier=((p - np.eye(3)[actual]) ** 2).sum(axis=1),
                          accuracy=p.argmax(axis=1) == actual)
    return scores.groupby("model")[["log_loss", "brier", "accuracy"]].mean()


def paired_loss(frame, model, reference):
    """Resample whole calendar weeks together, preserving match pairing."""
    p = frame[PROBS].to_numpy()
    losses = -np.log(p[np.arange(len(p)), frame.result.to_numpy()])
    weeks = frame.date.dt.to_period("W")
    totals = frame.assign(loss=losses).groupby([weeks, "model"]).loss.sum().unstack()
    diff = (totals[model] - totals[reference]).to_numpy()
    counts = frame[frame.model == model].groupby(weeks).size().to_numpy()
    indices = np.random.default_rng(42).integers(len(diff), size=(5000, len(diff)))
    samples = diff[indices].sum(axis=1) / counts[indices].sum(axis=1)
    return np.quantile(samples, [.025, .975])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--output", type=Path, help="Write test predictions to a new CSV")
    args = parser.parse_args()
    df = load(args.folder)
    validation = metrics(walk_forward(df, 2020, 2022, [60, 120, 180, 365]))
    best = validation.filter(like="M3_", axis=0).log_loss.idxmin()
    print("Validation", validation, sep="\n")
    test = walk_forward(df, 2023, 2025, [int(best.split("_")[1])])
    print("Test", metrics(test), sep="\n")
    for season, block in test.groupby("season"):
        print(season, metrics(block), sep="\n")
    for reference in ("M1", "M2", "Bet365"):
        print(best, "minus", reference, "95% interval", paired_loss(test, best, reference))
    if args.output:
        test.to_csv(args.output, index=False, mode="x")


if __name__ == "__main__":
    main()
