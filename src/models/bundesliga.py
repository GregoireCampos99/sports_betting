"""Results-only Bundesliga models. Probability order is home, draw, away."""
import numpy as np
from scipy.optimize import minimize_scalar


def score_matrix(home, away, rho=0.0):
    """Independent Poisson grid with Dixon-Coles low-score adjustments."""
    n = max(20, int(max(home, away) * 4 + 10))

    def poisson(rate):
        return np.exp(-rate) * np.cumprod(np.r_[1., rate / np.arange(1, n)])

    grid = np.outer(poisson(home), poisson(away))
    adjustment = grid[1, 1] * rho
    grid[:2, :2] += np.array([[-adjustment, adjustment], [adjustment, -adjustment]])
    if grid.min() < 0:
        raise ValueError("Invalid Dixon-Coles correction")
    return grid / grid.sum()


def outcomes(grid):
    return np.array([np.tril(grid, -1).sum(), grid.trace(), np.triu(grid, 1).sum()])


def elo(ratings, home, away):
    # Davidson extension. At equal adjusted strength the draw probability is 25%.
    ratio = 10 ** ((ratings[home] + 60 - ratings[away]) / 400)
    weights = np.array([ratio, 2 / 3 * np.sqrt(ratio), 1.])
    return weights / weights.sum()


def update_elo(ratings, home, away, result):
    p = elo(ratings, home, away)
    delta = 20 * (1 - result / 2 - p[0] - p[1] / 2)
    ratings[home] += delta
    ratings[away] -= delta


def fit_rates(history, teams, half_life=None, *, prior_strength=(1., 1.), goal_scale=(1., 1.)):
    """Adapt the World Cup iterative opponent adjustment to domestic home/away rates."""
    h, a, x, y, age = history
    w = np.ones(len(h)) if half_life is None else np.exp2(-age / half_life)
    # One pseudo-match avoids zero rates on small training samples.
    base_h = (w @ x + 1.5) / (w.sum() + 1)
    base_a = (w @ y + 1.3) / (w.sum() + 1)
    team, opponent = np.r_[h, a], np.r_[a, h]
    exposure = np.r_[w * base_h, w * base_a]
    goals = np.r_[w * x, w * y]
    prior = 8 * (base_h + base_a) / 2
    scored = np.bincount(team, goals, teams) + prior * prior_strength[0]
    conceded = np.bincount(opponent, goals, teams) + prior * prior_strength[1]
    attack = vulnerability = np.ones(teams)
    for _ in range(30):
        att = scored / (prior + np.bincount(team, exposure * vulnerability[opponent], teams))
        vul = conceded / (prior + np.bincount(opponent, exposure * attack[team], teams))
        if max(abs(att - attack).max(), abs(vul - vulnerability).max()) < 1e-6:
            attack, vulnerability = att, vul
            break
        attack, vulnerability = att, vul

    def rates(i, j):
        return base_h * attack[i] * vulnerability[j], base_a * attack[j] * vulnerability[i]

    rho = 0.
    if half_life is not None:
        mu, nu = rates(h, a)
        low = (x <= 1) & (y <= 1)
        slopes = np.where(x, 1., -mu) * np.where(y, -1., nu)
        # Only the four low scores contribute to the rho-dependent likelihood.
        def loss(r):
            tau = 1 + r * slopes[low]
            if (tau <= 0).any():
                return np.inf
            return -(w[low] @ np.log(tau)) + r * r

        rho = minimize_scalar(loss, bounds=(-.2, .2), method="bounded").x

    def predict(i, j, *, grid=False):
        m, n = rates(i, j)
        m, n = m * goal_scale[0], n * goal_scale[1]
        safe = np.clip(rho, -.999 / max(m, n), .999 / max(1., m * n))
        scores = score_matrix(m, n, safe)
        return scores if grid else outcomes(scores)

    return predict
