"""Φόρτωση χρονοσειρών έντασης άνθρακα (gCO2/kWh) σε κοινή μορφή.

Υποστηρίζονται δύο πηγές:
  * "paper":   τα CSV του αποθετηρίου dos-group/lets-wait-awhile (τοπική ώρα, 2020)
  * "emaps":   τα ωριαία CSV του Electricity Maps (ώρα UTC)

Έξοδος: pandas DataFrame με στήλες zone, ts (τοπική ώρα, χωρίς tz), ci
σε ανάλυση 30 λεπτών, όπως στο άρθρο (Ενότητα 3.3).
"""
import pandas as pd

# Ζώνη ώρας ανά περιοχή: το "νυχτερινό job στη 01:00" είναι σε τοπική ώρα.
TIMEZONES = {
    "GR": "Europe/Athens",
    "DE": "Europe/Berlin",
    "FR": "Europe/Paris",
    "GB": "Europe/London",
    "CA": "America/Los_Angeles",
}

PAPER_FILES = {"DE": "ger_ci.csv", "FR": "fr_ci.csv", "GB": "gb_ci.csv", "CA": "cal_ci.csv"}


def _to_30min(series: pd.Series) -> pd.Series:
    """Μέσος όρος ανά 30 λεπτά· τα ωριαία δεδομένα επαναλαμβάνονται (forward fill)."""
    s = series.sort_index()
    s = s[~s.index.duplicated()]
    return s.resample("30min").mean().ffill()


def load_paper(data_dir: str, zone: str, year: int = 2020) -> pd.DataFrame:
    s = pd.read_csv(f"{data_dir}/{PAPER_FILES[zone]}", index_col=0, parse_dates=True).iloc[:, 0]
    s = _to_30min(s.loc[str(year)])
    return pd.DataFrame({"zone": zone, "ts": s.index, "ci": s.values})


def load_energycharts(path: str, zone: str, year: int = 2024) -> pd.DataFrame:
    """CSV (datetime_utc, zone, carbon_intensity_gco2_kwh) υπολογισμένο από την ωριαία
    παραγωγή ανά καύσιμο του Energy-Charts (ENTSO-E) με τους συντελεστές IPCC του άρθρου."""
    df = pd.read_csv(path)
    df = df[df.zone == zone]
    ts = pd.to_datetime(df.datetime_utc, utc=True).dt.tz_convert(TIMEZONES[zone]).dt.tz_localize(None)
    s = pd.Series(df.carbon_intensity_gco2_kwh.values, index=ts).interpolate(limit=3)
    s = _to_30min(s).loc[str(year)]
    return pd.DataFrame({"zone": zone, "ts": s.index, "ci": s.values})


def _pick_ci_column(columns, kind: str) -> str:
    """Τα ονόματα στηλών του Electricity Maps αλλάζουν ανά έκδοση· βρίσκουμε τη σωστή."""
    cands = [c for c in columns if "carbon intensity" in c.lower()]
    want = "lca" if kind == "lca" else "direct"
    for c in cands:
        if want in c.lower() or (want == "lca" and "life cycle" in c.lower()):
            return c
    if not cands:
        raise ValueError(f"Δεν βρέθηκε στήλη έντασης άνθρακα στις: {list(columns)}")
    return cands[0]


def load_emaps(path: str, zone: str, kind: str = "lca") -> pd.DataFrame:
    """kind='lca' (κύκλος ζωής, όπως το άρθρο που χρησιμοποιεί τιμές IPCC) ή 'direct'."""
    df = pd.read_csv(path)
    tcol = next(c for c in df.columns if "datetime" in c.lower())
    ccol = _pick_ci_column(df.columns, kind)
    ts = pd.to_datetime(df[tcol], utc=True).dt.tz_convert(TIMEZONES[zone]).dt.tz_localize(None)
    s = pd.Series(df[ccol].astype(float).values, index=ts)
    s = _to_30min(s)
    return pd.DataFrame({"zone": zone, "ts": s.index, "ci": s.values})
