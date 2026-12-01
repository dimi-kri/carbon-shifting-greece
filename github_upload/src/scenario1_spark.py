"""Σενάριο Ι του Wiesner et al. (Middleware 2021, Ενότητα 5.1) σε PySpark.

Ένα μη διακοπτόμενο job 30 λεπτών κάθε μέρα, με βάση τη 01:00 (τοπική ώρα).
Για παράθυρο ευελιξίας ±W ώρες ο scheduler διαλέγει, ανάμεσα στις αφετηρίες
[01:00-W, 01:00+W], αυτή με τη μικρότερη *προβλεπόμενη* ένταση άνθρακα.
Η πρόβλεψη = πραγματική τιμή + θόρυβος N(0, σ), σ = 0.05 x ετήσιος μέσος της περιοχής.
Μετράμε την *πραγματική* ένταση στη θέση που επιλέχθηκε.

Παραδείγματα:
  # έλεγχος με τα δεδομένα του άρθρου (2020)
  python src/scenario1_spark.py --source paper --data-dir ../lets-wait-awhile/data \
      --zones DE FR GB CA --year 2020 --out results/paper2020

  # Ελλάδα, Γερμανία, Γαλλία 2024 από Electricity Maps
  python src/scenario1_spark.py --source emaps \
      --file GR=data/GR_2024_hourly.csv --file DE=data/DE_2024_hourly.csv \
      --file FR=data/FR_2024_hourly.csv --out results/emaps2024 \
      --job-kwh results/benchmark.json
"""
import argparse
import json
import os
import sys

import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(__file__))
from load_ci import load_emaps, load_energycharts, load_paper  # noqa: E402

WINDOWS_H = [w / 2 for w in range(0, 17)]  # 0, 0.5, ..., 8 ώρες (17 πειράματα, όπως στο άρθρο)
BASE_HOUR = 1


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["paper", "emaps", "energycharts"], required=True)
    p.add_argument("--data-dir", help="φάκελος data/ του repo lets-wait-awhile (source=paper)")
    p.add_argument("--zones", nargs="+", default=["DE", "FR", "GB", "CA"])
    p.add_argument("--year", type=int, default=2020)
    p.add_argument("--file", action="append", default=[], help="ZONE=path.csv (source=emaps)")
    p.add_argument("--ci-kind", choices=["lca", "direct"], default="lca")
    p.add_argument("--noise", type=float, default=0.05, help="σ ως κλάσμα του ετήσιου μέσου")
    p.add_argument("--reps", type=int, default=10, help="επαναλήψεις με θόρυβο")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--job-kwh", help="benchmark.json από το spark_energy_job.py (για απόλυτα gCO2)")
    p.add_argument("--out", required=True)
    return p.parse_args()


def load_all(args) -> pd.DataFrame:
    if args.source == "paper":
        frames = [load_paper(args.data_dir, z, args.year) for z in args.zones]
    elif args.source == "energycharts":
        frames = [load_energycharts(args.file[0], z, args.year) for z in args.zones]
    else:
        pairs = [f.split("=", 1) for f in args.file]
        frames = [load_emaps(path, zone, args.ci_kind) for zone, path in pairs]
    return pd.concat(frames, ignore_index=True)


def main():
    args = parse_args()
    os.makedirs(args.out, exist_ok=True)
    spark = (SparkSession.builder.appName("lets-wait-awhile-scenario1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    pdf = load_all(args)
    pdf.to_csv(f"{args.out}/ci_30min.csv", index=False)
    # Οι ώρες περνούν ως κείμενο: αλλιώς το Spark τις μετατοπίζει κατά τη ζώνη ώρας του υπολογιστή.
    pdf_s = pdf.assign(ts=pdf["ts"].dt.strftime("%Y-%m-%d %H:%M:%S"))
    ci = spark.createDataFrame(pdf_s).withColumn("ts", F.to_timestamp("ts"))

    # Ετήσιος μέσος ανά περιοχή -> σ του θορύβου
    stats = ci.groupBy("zone").agg(F.mean("ci").alias("mean_ci"))
    ci = ci.join(stats, "zone")

    # rep 0 = τέλεια πρόβλεψη, rep 1..R = πρόβλεψη με θόρυβο
    reps = spark.range(0, args.reps + 1).withColumnRenamed("id", "rep")
    fc = (ci.crossJoin(reps)
          .withColumn("forecast", F.when(F.col("rep") == 0, F.col("ci"))
                      .otherwise(F.col("ci") + F.randn(args.seed) * args.noise * F.col("mean_ci")))
          .cache())
    fc.count()  # σταθεροποιεί τον θόρυβο

    # Ένα job τη μέρα στη 01:00, για κάθε παράθυρο ±W
    days = (ci.select("zone", F.to_date("ts").alias("day")).distinct()
            .withColumn("base", F.to_timestamp(F.concat_ws(" ", F.col("day").cast("string"),
                                                           F.lit(f"{BASE_HOUR:02d}:00:00")))))
    wins = spark.createDataFrame([(w,) for w in WINDOWS_H], ["window_h"])
    jobs = days.crossJoin(wins)

    # Υποψήφιες αφετηρίες: ts στο [base-W, base+W]
    # (συγκρίσεις σε δευτερόλεπτα unix ώστε το range join να είναι απλό)
    fc = fc.withColumn("ts_s", F.col("ts").cast("long"))
    jobs = jobs.withColumn("base_s", F.col("base").cast("long"))
    cand = fc.alias("f").join(
        jobs.alias("j"),
        (F.col("f.zone") == F.col("j.zone"))
        & (F.col("f.ts_s") >= F.col("j.base_s") - F.col("j.window_h") * 3600)
        & (F.col("f.ts_s") <= F.col("j.base_s") + F.col("j.window_h") * 3600),
    ).select("j.zone", "f.rep", "j.day", "j.base", "j.window_h", "f.ts", "f.ci", "f.forecast")

    w = Window.partitionBy("zone", "rep", "day", "window_h").orderBy("forecast", "ts")
    chosen = (cand.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
              .withColumn("shift_h", (F.col("ts").cast("long") - F.col("base").cast("long")) / 3600))
    chosen.cache()

    per_rep = chosen.groupBy("zone", "rep", "window_h").agg(F.mean("ci").alias("avg_ci"),
                                                            F.count("*").alias("jobs"))
    res = per_rep.toPandas()
    res["forecast"] = res["rep"].apply(lambda r: "perfect" if r == 0 else f"noise{int(args.noise*100)}%")
    summ = (res.groupby(["zone", "forecast", "window_h"], as_index=False)
            .agg(avg_ci=("avg_ci", "mean"), jobs=("jobs", "first")))
    base = summ[summ.window_h == 0].set_index(["zone", "forecast"])["avg_ci"]
    summ["saving_pct"] = summ.apply(lambda r: 100 * (1 - r.avg_ci / base[(r.zone, r.forecast)]), axis=1)

    if args.job_kwh:
        kwh = json.load(open(args.job_kwh))["energy_kwh_mean"]
        summ["job_kwh"] = kwh
        summ["g_co2_per_year"] = summ["avg_ci"] * kwh * summ["jobs"]

    summ.sort_values(["zone", "forecast", "window_h"]).to_csv(f"{args.out}/scenario1_results.csv", index=False)

    # Ιστόγραμμα ώρας εκτέλεσης για ±8h με θόρυβο (ανάλογο του Σχήματος 9)
    hist = (chosen.filter((F.col("window_h") == 8.0) & (F.col("rep") > 0))
            .withColumn("slot", F.date_format("ts", "HH:mm"))
            .groupBy("zone", "slot").count().toPandas())
    hist["count"] = hist["count"] / args.reps
    hist.to_csv(f"{args.out}/slot_histogram_8h.csv", index=False)

    pd.set_option("display.width", 200)
    print(summ[summ.window_h.isin([0, 2, 4, 6, 8])].pivot_table(
        index="window_h", columns=["zone", "forecast"], values="saving_pct").round(1))
    spark.stop()


if __name__ == "__main__":
    main()
