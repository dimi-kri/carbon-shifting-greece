"""Διαγράμματα από τα αποτελέσματα του scenario1_spark.py.

  python src/plots.py results/paper2020
Παράγει:
  fig_savings.png   % μείωση CO2 ανά παράθυρο ευελιξίας (ανάλογο του Σχήματος 8)
  fig_daily.png     μέση ημερήσια καμπύλη έντασης άνθρακα, χειμώνας/καλοκαίρι (ανάλογο του Σχήματος 5)
  fig_slots.png     πού τοποθετήθηκαν τα jobs με παράθυρο ±8h (ανάλογο του Σχήματος 9)
"""
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

NAMES = {"GR": "Ελλάδα", "DE": "Γερμανία", "FR": "Γαλλία", "GB": "Μ. Βρετανία", "CA": "Καλιφόρνια"}
COLORS = {"GR": "#1f5fbf", "DE": "#2a9d6f", "FR": "#d9822b", "GB": "#7b5ea7", "CA": "#c0392b"}


def name(z):
    return NAMES.get(z, z)


def main(out):
    res = pd.read_csv(f"{out}/scenario1_results.csv")
    ci = pd.read_csv(f"{out}/ci_30min.csv", parse_dates=["ts"])
    hist = pd.read_csv(f"{out}/slot_histogram_8h.csv")
    zones = list(dict.fromkeys(ci.zone))

    # 1. Μείωση εκπομπών ανά παράθυρο
    fig, ax = plt.subplots(figsize=(7, 4))
    for z in zones:
        for fc, ls in [("perfect", ":"), (res.forecast[res.forecast != "perfect"].iloc[0], "-")]:
            d = res[(res.zone == z) & (res.forecast == fc)]
            ax.plot(d.window_h, d.saving_pct, ls, marker="o" if ls == "-" else None, ms=3,
                    color=COLORS.get(z), label=f"{name(z)}" if ls == "-" else None)
    ax.set_xlabel("Παράθυρο ευελιξίας γύρω από τη 01:00 (± ώρες)")
    ax.set_ylabel("Μείωση εκπομπών (%)")
    ax.set_title("Σενάριο Ι: νυχτερινό job 30 λεπτών (συνεχής: θόρυβος 5%, διακεκομμένη: τέλεια πρόβλεψη)",
                 fontsize=9)
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(f"{out}/fig_savings.png", dpi=200)

    # 2. Ημερήσια καμπύλη, χειμώνας (Δεκ-Φεβ) και καλοκαίρι (Ιούν-Αύγ)
    ci["hour"] = ci.ts.dt.hour + ci.ts.dt.minute / 60
    ci["season"] = ci.ts.dt.month.map(lambda m: "χειμώνας" if m in (12, 1, 2)
                                      else "καλοκαίρι" if m in (6, 7, 8) else None)
    fig, ax = plt.subplots(figsize=(7, 4))
    for z in zones:
        for s, ls in [("χειμώνας", "-"), ("καλοκαίρι", "--")]:
            d = ci[(ci.zone == z) & (ci.season == s)].groupby("hour").ci.mean()
            ax.plot(d.index, d.values, ls, color=COLORS.get(z), label=f"{name(z)}, {s}")
    ax.axvline(1, color="grey", lw=0.8)
    ax.set_xticks(range(0, 25, 3))
    ax.set_xlabel("Ώρα (τοπική)")
    ax.set_ylabel("Ένταση άνθρακα (gCO₂/kWh)")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=7, ncol=2)
    fig.tight_layout()
    fig.savefig(f"{out}/fig_daily.png", dpi=200)

    # 3. Πού πήγαν τα jobs με ±8h
    order = [f"{h:02d}:{m:02d}" for h in list(range(17, 24)) + list(range(0, 10)) for m in (0, 30)]
    order = order[: order.index("09:00") + 1]
    fig, axes = plt.subplots(1, len(zones), figsize=(3 * len(zones), 2.8), sharey=False)
    for ax, z in zip(axes if len(zones) > 1 else [axes], zones):
        d = hist[hist.zone == z].set_index("slot")["count"].reindex(order, fill_value=0)
        ax.bar(range(len(order)), d.values, color=COLORS.get(z))
        ax.set_xticks(range(0, len(order), 8))
        ax.set_xticklabels(order[::8], fontsize=7)
        ax.set_title(name(z), fontsize=9)
    axes[0].set_ylabel("Αριθμός jobs")
    fig.tight_layout()
    fig.savefig(f"{out}/fig_slots.png", dpi=200)
    print("ok:", out)


if __name__ == "__main__":
    main(sys.argv[1])
