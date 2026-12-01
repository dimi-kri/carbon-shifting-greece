"""Πραγματικό Spark batch job με μέτρηση ενέργειας (CodeCarbon).

Το άρθρο δεν μετρά την ενέργεια κανενός job· στο Σενάριο Ι υποθέτει απλώς ένα job 30 λεπτών.
Εδώ τρέχουμε ένα τυπικό "νυχτερινό" ETL job σε PySpark (συνάθροιση ωριαίων μετρήσεων
έξυπνων μετρητών + join με πίνακα πελατών) και μετράμε διάρκεια και kWh.

  python src/spark_energy_job.py --rows 20000000 --repeats 5 --out results/benchmark.json

Σε Linux με Intel/AMD το CodeCarbon διαβάζει τους μετρητές RAPL (πραγματική μέτρηση CPU).
Αλλιώς εκτιμά από το TDP του επεξεργαστή· το πεδίο "measurement" στο JSON λέει ποιο ισχύει.
"""
import argparse
import json
import statistics
import time

from codecarbon import OfflineEmissionsTracker
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def etl_job(spark, rows: int):
    meters = max(rows // 8760, 1)  # ένα έτος ωριαίων μετρήσεων ανά μετρητή
    readings = (spark.range(rows)
                .withColumn("meter_id", F.col("id") % meters)
                .withColumn("hour", (F.col("id") / meters).cast("int") % 24)
                .withColumn("kwh", F.abs(F.randn(7)) * 0.4 + F.when(F.col("hour").between(18, 22), 0.6)
                            .otherwise(0.2)))
    customers = (spark.range(meters).withColumnRenamed("id", "meter_id")
                 .withColumn("region", (F.col("meter_id") % 13).cast("string")))
    out = (readings.join(customers, "meter_id")
           .groupBy("region", "hour")
           .agg(F.sum("kwh").alias("total_kwh"), F.avg("kwh").alias("avg_kwh"),
                F.expr("percentile_approx(kwh, 0.95)").alias("p95_kwh")))
    return out.collect()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=20_000_000)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--out", default="results/benchmark.json")
    p.add_argument("--driver-memory", default="4g", help="μνήμη Spark (η προεπιλογή του Spark, 1g, δεν αρκεί)")
    args = p.parse_args()

    spark = (SparkSession.builder.appName("nightly-etl-benchmark")
             .master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "32").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    etl_job(spark, 100_000)  # ζέσταμα JVM, δεν μετράει

    runs = []
    for i in range(args.repeats):
        tracker = OfflineEmissionsTracker(country_iso_code="GRC", log_level="error",
                                          save_to_file=False, measure_power_secs=1)
        tracker.start()
        t0 = time.time()
        etl_job(spark, args.rows)
        dur = time.time() - t0
        tracker.stop()
        e = tracker.final_emissions_data
        runs.append({"run": i, "duration_s": dur, "energy_kwh": e.energy_consumed,
                     "cpu_kwh": e.cpu_energy, "ram_kwh": e.ram_energy})
        print(f"run {i}: {dur:.1f} s, {e.energy_consumed * 1000:.3f} Wh")

    kwh = [r["energy_kwh"] for r in runs]
    result = {
        "rows": args.rows,
        "repeats": args.repeats,
        "duration_s_mean": statistics.mean(r["duration_s"] for r in runs),
        "energy_kwh_mean": statistics.mean(kwh),
        "energy_kwh_std": statistics.stdev(kwh) if len(kwh) > 1 else 0.0,
        "measurement": getattr(e, "cpu_model", "") + " | tracking_mode=" + str(getattr(e, "tracking_mode", "")),
        "runs": runs,
    }
    json.dump(result, open(args.out, "w"), indent=2)
    print(json.dumps({k: v for k, v in result.items() if k != "runs"}, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
