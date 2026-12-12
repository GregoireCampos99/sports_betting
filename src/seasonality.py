"""Fixed Bundesliga seasonality experiments. Never select models on evaluation rows."""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from .benchmark import load, ODDS, PROBS, metrics, paired_loss
from .models.bundesliga import fit_rates
from .markets import performance

CANDIDATES = ("M3", "M4", "M5", "M6", "M7")
PHASES = ["01-05", "06-17", "18-22", "23-29", "30-34"]


def annotate(df):
    df = df.sort_values("date", kind="stable").reset_index(drop=True).copy()
    previous = set()
    df["prom_h"] = False
    df["prom_a"] = False
    for _, block in df.groupby("season"):
        if previous:
            df.loc[block.index, "prom_h"] = ~block.HomeTeam.isin(previous)
            df.loc[block.index, "prom_a"] = ~block.AwayTeam.isin(previous)
        previous = set(block.HomeTeam) | set(block.AwayTeam)
    # Round proxy from order played. No official matchday information in D1.
    df["round"] = df.groupby("season").cumcount() // 9 + 1
    df["phase"] = pd.cut(df["round"], [0, 5, 17, 22, 29, 34], labels=PHASES)
    gap = df.groupby("season").date.diff().dt.days
    restart = df.date.where(gap.ge(14) & df.date.dt.month.eq(1)).groupby(df.season).ffill()
    df["restart"] = (df.date - restart).dt.days.lt(14)
    return df


def promoted_prior(past):
    # Estimate relative to venue-specific averages. Shrink with one neutral team-season.
    home, away = past.FTHG.mean(), past.FTAG.mean()
    h, a = past.prom_h, past.prom_a
    prior = 17 * (home + away)
    scored = past.FTHG[h].sum() + past.FTAG[a].sum()
    allowed = past.FTAG[h].sum() + past.FTHG[a].sum()
    return ((scored + prior) / (h.sum()*home + a.sum()*away + prior),
            (allowed + prior) / (h.sum()*away + a.sum()*home + prior))


def phase_scale(past, phase):
    goals = past[["FTHG", "FTAG"]]
    mean = goals.mean()
    subset = goals[past.phase == phase]
    return ((subset.sum() / mean + 306) / (len(subset) + 306)).to_numpy()


def predict(df, start, stop, models):
    dates = df.date.to_numpy(dtype="datetime64[D]").astype(int)
    clubs = pd.Index(pd.unique(pd.concat([df.HomeTeam, df.AwayTeam])))
    h, a = clubs.get_indexer(df.HomeTeam), clubs.get_indexer(df.AwayTeam)
    x, y = df.FTHG.to_numpy(), df.FTAG.to_numpy()
    seasons = df.season.to_numpy()
    rows = []
    for year, block in df[df.season.between(start, stop)].groupby("season"):
        past = df[df.season < year]
        newcomer = ~clubs.isin(df.loc[df.season == year-1, ["HomeTeam", "AwayTeam"]].values.ravel())
        # Only active entrants get priors, never relegated opponents in the history.
        active = clubs.isin(block[["HomeTeam", "AwayTeam"]].values.ravel())
        priors = tuple(np.where(newcomer & active, v, 1.) for v in promoted_prior(past))
        scales = {phase: phase_scale(past, phase) for phase in PHASES}
        for (_, phase), day in block.groupby(["date", "phase"], observed=True):
            i = day.index[0]
            end = dates.searchsorted(dates[i] - 1)
            age = dates[i] - dates[:end]
            # Adding effective age multiplies the decay by 0.6 per boundary.
            seasonal_age = age - 365 * np.log2(.6) * (year - seasons[:end])
            fits = {}
            for name in models:
                effective = seasonal_age if name in ("M4", "M6", "M7") else age
                history = h[:end], a[:end], x[:end], y[:end], effective
                fits[name] = fit_rates(history, len(clubs), 365,
                                       prior_strength=priors if name in ("M5", "M6", "M7") else (1., 1.),
                                       goal_scale=scales[phase] if name == "M7" else (1., 1.))
            for j in day.index:
                odds = df.loc[j, ODDS].to_numpy(float)
                result = 1 - int(np.sign(x[j]-y[j]))
                for name, fit in fits.items():
                    p = fit(h[j], a[j])
                    rows.append((j, name, result, *p))
                rows.append((j, "Market", result, *((1/odds)/(1/odds).sum())))
    out = pd.DataFrame(rows, columns=["fixture", "model", "result", *PROBS])
    out = out.join(df[["date", "season", "HomeTeam", "AwayTeam", "phase", "prom_h",
                       "prom_a", "restart", *ODDS]], on="fixture")
    p = out[PROBS].to_numpy()
    odds = out[ODDS].to_numpy()
    out["loss"] = -np.log(p[np.arange(len(out)), out.result])
    ev = p * odds - 1
    pick = ev.argmax(axis=1)
    out["selected"] = ev.max(axis=1) > 0
    out["profit"] = (pick == out.result) * odds[np.arange(len(out)), pick] - 1
    out.loc[~out.selected, "profit"] = 0
    return out


def summarize(out, winner):
    summary = metrics(out)
    for name, g in out.groupby("model"):
        if name != "Market":
            for key, value in performance(g[g.selected]).items():
                summary.loc[name, key] = value
    print(summary.round(5).to_string())
    if winner != "M3":
        print("Paired loss interval vs M3", paired_loss(out, winner, "M3"))
    return summary


def diagnostics(df, test, output):
    from scipy.stats import chi2_contingency

    goals = df.FTHG + df.FTAG
    phase = df.assign(goals=goals, home_win=df.FTHG > df.FTAG,
                      draw=df.FTHG == df.FTAG).groupby("phase", observed=True)
    table = phase.agg(matches=("goals", "size"), mean_goals=("goals", "mean"),
                      home_rate=("home_win", "mean"), draw_rate=("draw", "mean"))
    table.to_csv(output / "scoring.csv")
    print(table)
    counts = pd.crosstab(df.phase, goals.clip(upper=5))
    print("Exploratory goals 0 through 5+ by phase, chi-square p", chi2_contingency(counts).pvalue)

    # Compare adjacent 17-game blocks for the same clubs.
    teams = pd.concat([pd.DataFrame(dict(date=df.date, season=df.season, club=df.HomeTeam,
                                        gd=df.FTHG-df.FTAG)),
                       pd.DataFrame(dict(date=df.date, season=df.season, club=df.AwayTeam,
                                        gd=df.FTAG-df.FTHG))]).sort_values("date")
    half = teams.groupby(["season", "club"]).cumcount() // 17
    halves = teams.groupby(["season", "club", half]).gd.mean().unstack().reset_index()
    previous = halves[["season", "club", 1]].copy()
    previous.season += 1
    matched = halves.merge(previous.rename(columns={1: "last"}), on=["season", "club"])
    print("Returning clubs", len(matched), "within / across correlations",
          matched[0].corr(matched[1]), matched[0].corr(matched["last"]))

    summaries = []
    for name, g in test.groupby("model"):
        groups = {phase: g.phase == phase for phase in PHASES}
        groups.update(promoted=g.prom_h | g.prom_a, incumbents=~(g.prom_h | g.prom_a),
                      restart=g.restart, other=~g.restart, all=g.season.notna())
        for key, mask in groups.items():
            part = g[mask]
            bets = part[part.selected]
            promoted = pd.concat([part[part.prom_h].assign(side=0),
                                  part[part.prom_a].assign(side=2)])
            probs = promoted[PROBS].to_numpy()[np.arange(len(promoted)), promoted.side]
            summaries.append(dict(model=name, group=key, matches=len(part), loss=part.loss.mean(),
                                  bets=len(bets), profit=bets.profit.sum(), roi=bets.profit.mean(),
                                  promoted_sides=len(promoted), expected=probs.mean() if len(probs) else np.nan,
                                  actual=(promoted.side == promoted.result).mean()))
    report = pd.DataFrame(summaries)
    report.to_csv(output / "diagnostics.csv", index=False)
    print(report[report.model == "M3"].round(4).to_string(index=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--fresh", type=Path)
    args = parser.parse_args()
    df = annotate(load(args.folder))
    val = predict(df, 2020, 2022, CANDIDATES)
    scores = metrics(val).loc[list(CANDIDATES)]
    winner = scores.log_loss.idxmin()
    print("Validation", scores, "Frozen choice: " + winner, sep="\n", flush=True)
    test = predict(df, 2023, 2025, CANDIDATES)
    args.output.mkdir(parents=True, exist_ok=False)
    scores.to_csv(args.output / "validation.csv")
    summarize(test, winner).to_csv(args.output / "historical.csv")
    test.to_csv(args.output / "predictions.csv", index=False)
    print(test.groupby(["season", "model"]).loss.mean().unstack())
    diagnostics(df, test, args.output)
    if args.fresh:
        fresh = pd.read_csv(args.fresh, encoding="utf-8-sig")
        fresh["date"] = pd.to_datetime(fresh.Date, format="%d/%m/%Y")
        fresh["season"] = 2026
        fresh = fresh[fresh.date <= "2026-12-06"].copy()
        if (len(fresh) != 108 or not fresh.Div.eq("D1").all()
                or not fresh.date.ge("2026-07-01").all()
                or fresh[["HomeTeam", "AwayTeam"]].duplicated().any()
                or not (fresh[ODDS] > 1).all().all()
                or not (fresh[["FTHG", "FTAG"]] >= 0).all().all()):
            raise ValueError("Expected 108 complete D1 fixtures through December 6")
        combined = annotate(pd.concat([df, fresh], ignore_index=True))
        check = predict(combined, 2026, 2026, sorted({"M3", winner}))
        print("Fresh season entrants", check.loc[check.prom_h, "HomeTeam"].unique())
        summarize(check, winner).to_csv(args.output / "fresh.csv")
        check.to_csv(args.output / "fresh_predictions.csv", index=False)


if __name__ == "__main__":
    main()
