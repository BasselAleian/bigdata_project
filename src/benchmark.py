"""
Mesure des alternatives envisagées, sur les mêmes CSV bruts et la même question
(part de personnages féminins par éditeur et par décennie) :
  - pandas (mono-thread, en mémoire)
  - DuckDB (moteur SQL embarqué, colonnaire)
  - formats : taille CSV vs Parquet (Snappy / Zstd)
Les temps Spark sont relus dans le run_logs du pipeline (`--spark-metrics`).

Usage : python src/benchmark.py --raw data/verify/raw [--spark-metrics data/verify/latest.json] [--repeat 5]
"""
import argparse
import glob
import json
import os
import statistics
import tempfile
import time

import duckdb
import pandas as pd


def files(raw):
    dc = glob.glob(f"{raw}/**/dc-wikia-data.csv", recursive=True)[0]
    mv = glob.glob(f"{raw}/**/marvel-wikia-data.csv", recursive=True)[0]
    return dc, mv


def run_pandas(dc, mv):
    a = pd.read_csv(dc).rename(columns={"YEAR": "year"}).assign(publisher="DC")
    b = pd.read_csv(mv).rename(columns={"Year": "year"}).assign(publisher="Marvel")
    d = pd.concat([a, b])
    d = d[d["year"].notna() & d["SEX"].notna()]
    d = d.assign(decade=(d["year"] // 10 * 10).astype(int), f=d["SEX"].eq("Female Characters"))
    return d.groupby(["publisher", "decade"]).agg(n=("f", "size"), nf=("f", "sum")).reset_index()


def run_duckdb(dc, mv):
    q = f"""
    WITH u AS (
      SELECT 'DC' AS publisher, YEAR AS year, SEX FROM read_csv_auto('{dc}')
      UNION ALL
      SELECT 'Marvel', Year, SEX FROM read_csv_auto('{mv}'))
    SELECT publisher, CAST(floor(year/10)*10 AS INT) AS decade, count(*) n,
           sum(CASE WHEN SEX='Female Characters' THEN 1 ELSE 0 END) nf
    FROM u WHERE year IS NOT NULL AND SEX IS NOT NULL GROUP BY ALL ORDER BY ALL"""
    return duckdb.sql(q).df()


def run_spark(dc, mv, spark):
    from pyspark.sql import functions as F
    a = spark.read.option("header", True).option("inferSchema", True).csv(dc).withColumnRenamed("YEAR", "year").withColumn("publisher", F.lit("DC"))
    b = spark.read.option("header", True).option("inferSchema", True).csv(mv).withColumnRenamed("Year", "year").withColumn("publisher", F.lit("Marvel"))
    u = a.select("publisher", "year", "SEX").unionByName(b.select("publisher", "year", "SEX"))
    return (u.filter(F.col("year").isNotNull() & F.col("SEX").isNotNull())
             .groupBy("publisher", (F.floor(F.col("year") / 10) * 10).alias("decade"))
             .agg(F.count("*").alias("n"), F.sum((F.col("SEX") == "Female Characters").cast("int")).alias("nf"))
             .collect())


def make_scaled(dc, mv, factor, out):
    """Réplique les CSV `factor` fois (simulation d'un dataset 100x plus gros, NON déposé en raw)."""
    paths = []
    for src in (dc, mv):
        dst = os.path.join(out, f"x{factor}_" + os.path.basename(src))
        with open(src) as f:
            header, body = f.readline(), f.read()
        if not body.endswith("\n"):
            body += "\n"
        with open(dst, "w") as g:
            g.write(header)
            for _ in range(factor):
                g.write(body)
        paths.append(dst)
    return paths


def bench(fn, *args, repeat=5):
    ts = []
    for _ in range(repeat):
        t = time.perf_counter(); fn(*args); ts.append(time.perf_counter() - t)
    return round(statistics.median(ts), 3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True)
    ap.add_argument("--spark-metrics", default=None)
    ap.add_argument("--repeat", type=int, default=5)
    ap.add_argument("--scale", type=int, default=100, help="facteur de simulation (0 = désactivé)")
    ap.add_argument("--with-spark", action="store_true", help="mesure aussi Spark sur la même requête")
    ap.add_argument("--master", default="local[*]", help="local[*] : comparaison à machine égale")
    a = ap.parse_args()
    dc, mv = files(a.raw)
    spark = None
    if a.with_spark:
        from pyspark.sql import SparkSession
        b = SparkSession.builder.appName("bigdata_project_benchmark")
        spark = (b.master(a.master) if a.master else b).getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")

    res = {"pandas_s (médiane)": bench(run_pandas, dc, mv, repeat=a.repeat),
           "duckdb_s (médiane)": bench(run_duckdb, dc, mv, repeat=a.repeat)}
    p, d = run_pandas(dc, mv), run_duckdb(dc, mv)
    res["pandas_duckdb_mêmes_résultats"] = bool(
        (p.sort_values(["publisher", "decade"])[["n", "nf"]].values ==
         d.sort_values(["publisher", "decade"])[["n", "nf"]].values).all())

    csv_size = os.path.getsize(dc) + os.path.getsize(mv)
    df = pd.concat([pd.read_csv(dc).rename(columns={"YEAR": "year"}), pd.read_csv(mv).rename(columns={"Year": "year"})])
    with tempfile.TemporaryDirectory() as t:
        sizes = {}
        for codec in ["snappy", "zstd"]:
            f = f"{t}/x_{codec}.parquet"; df.to_parquet(f, compression=codec); sizes[codec] = os.path.getsize(f)
    res["csv_bytes"] = csv_size
    res["parquet_snappy_bytes"] = sizes["snappy"]
    res["parquet_zstd_bytes"] = sizes["zstd"]
    res["ratio_csv_sur_parquet_zstd"] = round(csv_size / sizes["zstd"], 2)

    if a.spark_metrics and os.path.exists(a.spark_metrics):
        m = json.loads(open(a.spark_metrics).read().strip().splitlines()[0])
        res["spark_master"] = m["master"]
        res["spark_timings_s"] = m["timings_s"]

    if spark:
        res["spark_s (médiane, même requête)"] = bench(run_spark, dc, mv, spark, repeat=a.repeat)
    if a.scale:
        with tempfile.TemporaryDirectory() as t:
            sdc, smv = make_scaled(dc, mv, a.scale, t)
            res[f"x{a.scale}_csv_bytes"] = os.path.getsize(sdc) + os.path.getsize(smv)
            r = max(1, a.repeat // 2)
            res[f"x{a.scale}_pandas_s"] = bench(run_pandas, sdc, smv, repeat=r)
            res[f"x{a.scale}_duckdb_s"] = bench(run_duckdb, sdc, smv, repeat=r)
            if spark:
                res[f"x{a.scale}_spark_s"] = bench(run_spark, sdc, smv, spark, repeat=r)
    if spark:
        res["spark_master_benchmark"] = spark.sparkContext.master
        spark.stop()
    print(json.dumps(res, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
