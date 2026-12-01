"""Απόλυτες εκπομπές CO2 από τη μετρημένη ισχύ του Spark job.

Το Σενάριο Ι υποθέτει job 30 λεπτών. Από το benchmark.json παίρνουμε τη μέση ισχύ
του πραγματικού Spark job (kWh / διάρκεια) και υπολογίζουμε την ενέργεια ενός job 30 λεπτών.
Εκπομπές ανά έτος = ενέργεια job x μέση ένταση στη θέση εκτέλεσης x αριθμός jobs.

  python src/absolute_emissions.py results/benchmark.json results/greece2024
"""
import json
import sys

import pandas as pd

JOB_MINUTES = 30


def main(bench_path, res_dir):
    b = json.load(open(bench_path))
    power_w = b["energy_kwh_mean"] * 1000 / (b["duration_s_mean"] / 3600)
    job_kwh = power_w / 1000 * JOB_MINUTES / 60

    r = pd.read_csv(f"{res_dir}/scenario1_results.csv")
    r = r[r.forecast != "perfect"]
    r["kg_co2_year"] = r.avg_ci * job_kwh * r.jobs / 1000
    base = r[r.window_h == 0].set_index("zone").kg_co2_year
    r["kg_saved_year"] = r.zone.map(base) - r.kg_co2_year

    out = r[r.window_h.isin([0, 2, 4, 6, 8])][["zone", "window_h", "avg_ci", "kg_co2_year", "kg_saved_year", "saving_pct"]]
    out = out.round({"avg_ci": 1, "kg_co2_year": 2, "kg_saved_year": 2, "saving_pct": 1})
    out.to_csv(f"{res_dir}/absolute_emissions.csv", index=False)
    print(f"Μετρημένη μέση ισχύς Spark job: {power_w:.1f} W ({b['measurement']})")
    print(f"Ενέργεια job {JOB_MINUTES} λεπτών: {job_kwh * 1000:.1f} Wh")
    print(out.to_string(index=False))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
