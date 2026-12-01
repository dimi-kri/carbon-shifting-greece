"""Figures for the IEEE paper (English labels, single-column PDF).

  python src/paper_figures.py
Reads results/paper2020 and results/greece2024, writes paper/figures/*.pdf
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

OUT = "paper/figures"
NAMES = {"GR": "Greece", "DE": "Germany", "FR": "France", "GB": "Great Britain", "CA": "California"}
COLORS = {"GR": "#1f5fbf", "DE": "#2a9d6f", "FR": "#d9822b", "GB": "#7b5ea7", "CA": "#c0392b"}
PAPER_8H = {"CA": 33.7, "DE": 11.2, "GB": 7.4, "FR": 4.1}  # Wiesner et al., Fig. 8, +-8h, 5% error

plt.rcParams.update({"font.size": 8, "axes.titlesize": 8, "axes.labelsize": 8, "legend.fontsize": 7,
                     "xtick.labelsize": 7, "ytick.labelsize": 7, "font.family": "serif",
                     "axes.spines.top": False, "axes.spines.right": False})
W = 3.45  # IEEE column width in inches


def noisy(r):
    return r[r.forecast != "perfect"]


def fig_repro():
    r = noisy(pd.read_csv("results/paper2020/scenario1_results.csv"))
    fig, ax = plt.subplots(figsize=(W, 2.2))
    for z in ["CA", "DE", "GB", "FR"]:
        d = r[r.zone == z]
        ax.plot(d.window_h, d.saving_pct, "-o", ms=2.5, lw=1.2, color=COLORS[z], label=NAMES[z])
        ax.plot([8], [PAPER_8H[z]], marker="x", ms=6, mew=1.5, color=COLORS[z], ls="none")
    ax.plot([], [], "kx", ls="none", label="Reported by Wiesner et al.")
    ax.set_xlabel("Flexibility window around 01:00 (± hours)")
    ax.set_ylabel("Emission reduction (%)")
    ax.set_xticks(range(0, 9))
    ax.grid(alpha=0.3, lw=0.5)
    ax.legend(ncol=2, frameon=False, loc="upper left")
    fig.tight_layout(pad=0.3)
    fig.savefig(f"{OUT}/repro2020.pdf")


def fig_daily():
    ci = pd.read_csv("results/greece2024/ci_30min.csv", parse_dates=["ts"])
    ci["hour"] = ci.ts.dt.hour + ci.ts.dt.minute / 60
    season = ci.ts.dt.month.map(lambda m: "Winter (Dec–Feb)" if m in (12, 1, 2)
                                else "Summer (Jun–Aug)" if m in (6, 7, 8) else None)
    ci["season"] = season
    fig, axes = plt.subplots(1, 2, figsize=(W, 2.0), sharey=True)
    for ax, s in zip(axes, ["Winter (Dec–Feb)", "Summer (Jun–Aug)"]):
        for z in ["GR", "DE", "FR"]:
            d = ci[(ci.zone == z) & (ci.season == s)].groupby("hour").ci.mean()
            ax.plot(d.index, d.values, color=COLORS[z], lw=1.2, label=NAMES[z])
        ax.axvline(1, color="grey", lw=0.7, ls="--")
        ax.set_title(s)
        ax.set_xticks([0, 6, 12, 18, 24])
        ax.set_xlabel("Local time (h)")
        ax.grid(alpha=0.3, lw=0.5)
    axes[0].set_ylabel("Carbon intensity (gCO$_2$/kWh)")
    axes[1].legend(frameon=False, loc="lower left")
    fig.tight_layout(pad=0.3)
    fig.savefig(f"{OUT}/daily2024.pdf")


def fig_savings():
    r = pd.read_csv("results/greece2024/scenario1_results.csv")
    fig, ax = plt.subplots(figsize=(W, 2.2))
    for z in ["GR", "DE", "FR"]:
        d = noisy(r)[noisy(r).zone == z]
        p = r[(r.zone == z) & (r.forecast == "perfect")]
        ax.plot(d.window_h, d.saving_pct, "-o", ms=2.5, lw=1.2, color=COLORS[z], label=NAMES[z])
        ax.plot(p.window_h, p.saving_pct, ":", lw=1, color=COLORS[z])
    ax.plot([], [], "k:", lw=1, label="Perfect forecast")
    ax.set_xlabel("Flexibility window around 01:00 (± hours)")
    ax.set_ylabel("Emission reduction (%)")
    ax.set_xticks(range(0, 9))
    ax.grid(alpha=0.3, lw=0.5)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout(pad=0.3)
    fig.savefig(f"{OUT}/savings2024.pdf")


def fig_slots():
    h = pd.read_csv("results/greece2024/slot_histogram_8h.csv")
    order = [f"{hh:02d}:{mm:02d}" for hh in list(range(17, 24)) + list(range(0, 10)) for mm in (0, 30)]
    order = order[: order.index("09:00") + 1]
    fig, ax = plt.subplots(figsize=(W, 1.8))
    width = 0.28
    for i, z in enumerate(["GR", "DE", "FR"]):
        d = h[h.zone == z].set_index("slot")["count"].reindex(order, fill_value=0)
        ax.bar([x + (i - 1) * width for x in range(len(order))], d.values, width=width,
               color=COLORS[z], label=NAMES[z])
    ax.set_xticks(range(0, len(order), 4))
    ax.set_xticklabels(order[::4])
    ax.set_xlabel("Start time chosen by the scheduler (window ±8 h)")
    ax.set_ylabel("Jobs per year")
    ax.legend(frameon=False, loc="upper center", ncol=3)
    ax.grid(axis="y", alpha=0.3, lw=0.5)
    fig.tight_layout(pad=0.3)
    fig.savefig(f"{OUT}/slots2024.pdf")


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    fig_repro()
    fig_daily()
    fig_savings()
    fig_slots()
    print("written:", sorted(os.listdir(OUT)))
