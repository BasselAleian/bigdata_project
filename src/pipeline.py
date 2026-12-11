"""
Pipeline Spark médaillon : raw (CSV sur S3) -> bronze -> silver -> gold.

Question : la part de personnages féminins créés par Marvel et DC a-t-elle progressé
décennie après décennie, et les personnages féminins sont-ils aussi visibles
(nombre d'apparitions) et aussi souvent « méchants » que les masculins ?

Usage sur Onyxia (service vscode-pyspark) :
    spark-submit --master "local[*]" src/pipeline.py --base s3a://$BUCKET/bigdata_project
Usage en local (test) :
    python src/pipeline.py --base file://$PWD/data --master "local[*]"
"""
import argparse
import json
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession, functions as F, types as T

MONTHS = {m: i for i, m in enumerate(
    ["January", "February", "March", "April", "May", "June", "July",
     "August", "September", "October", "November", "December"], start=1)}
MONTHS_ABBR = {k[:3]: v for k, v in MONTHS.items()}

UNIVERSE_RE = r" \((Earth-[^)]+|New Earth)\)$"


def raw_schema(year_col):
    """Schéma explicite : tout en string à l'ingestion (on type en silver).
    Les deux fichiers n'ont pas le même nom de colonne pour l'année (YEAR / Year)."""
    cols = ["page_id", "name", "urlslug", "ID", "ALIGN", "EYE", "HAIR", "SEX", "GSM",
            "ALIVE", "APPEARANCES", "FIRST APPEARANCE", year_col]
    fields = [T.StructField(c, T.StringType(), True) for c in cols]
    fields.append(T.StructField("_corrupt_record", T.StringType(), True))
    return T.StructType(fields)


def build_spark(master):
    b = SparkSession.builder.appName("bigdata_project_comics")
    if master:
        b = b.master(master)
    # Sur Onyxia, les identifiants S3 sont fournis en variables d'environnement.
    ep = os.environ.get("AWS_S3_ENDPOINT")
    if ep:
        if not ep.startswith("http"):
            ep = "https://" + ep
        b = (b.config("spark.hadoop.fs.s3a.endpoint", ep)
              .config("spark.hadoop.fs.s3a.path.style.access", "true")
              .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
              .config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", ""))
              .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", "")))
        if os.environ.get("AWS_SESSION_TOKEN"):
            b = (b.config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
                  .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                          "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"))
    b = b.config("spark.sql.session.timeZone", "Europe/Paris")
    return b.getOrCreate()


def timed(metrics, name):
    class _T:
        def __enter__(self):
            self.t = time.perf_counter()
        def __exit__(self, *a):
            metrics["timings_s"][name] = round(time.perf_counter() - self.t, 2)
            print(f"[timing] {name}: {metrics['timings_s'][name]} s")
    return _T()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True, help="ex: s3a://bucket/bigdata_project")
    ap.add_argument("--master", default=None, help="ex: local[*] (laisser vide sur Onyxia)")
    ap.add_argument("--keep-ui-seconds", type=int, default=0,
                    help="garde la Spark UI ouverte N secondes à la fin (pour la capture d'écran)")
    args = ap.parse_args()
    base = args.base.rstrip("/")
    run_id = datetime.now(ZoneInfo("Europe/Paris")).strftime("%Y%m%dT%H%M%S")

    spark = build_spark(args.master)
    spark.sparkContext.setLogLevel("WARN")
    ns = os.environ.get("KUBERNETES_NAMESPACE", "?")
    print(f"== Pipeline run {run_id} | namespace {ns} | master {spark.sparkContext.master} | Spark {spark.version}")
    print(f"== Spark UI : {spark.sparkContext.uiWebUrl}")

    metrics = {"run_id": run_id, "namespace": ns, "master": spark.sparkContext.master,
               "spark_version": spark.version, "timings_s": {}, "counts": {}}
    quality = {}

    # ------------------------------------------------------------------ BRONZE
    with timed(metrics, "bronze"):
        frames = []
        for pub, ycol in [("DC", "YEAR"), ("Marvel", "Year")]:
            df = (spark.read
                  .option("header", True).option("escape", '"').option("mode", "PERMISSIVE")
                  .option("columnNameOfCorruptRecord", "_corrupt_record")
                  .schema(raw_schema(ycol))
                  .csv(f"{base}/raw/comics/publisher={pub.lower()}/*.csv")
                  .withColumnRenamed(ycol, "YEAR"))
            frames.append(df.withColumn("publisher", F.lit(pub))
                            .withColumn("_source_file", F.col("_metadata.file_path")))
        bronze = (frames[0].unionByName(frames[1])
                  .withColumn("_ingested_at", F.current_timestamp())
                  .withColumn("_run_id", F.lit(run_id)))
        bronze = bronze.cache()
        n_bronze = bronze.count()
        quality["corrupt_records"] = bronze.filter(F.col("_corrupt_record").isNotNull()).count()
        bronze.drop("_corrupt_record").write.mode("overwrite").partitionBy("publisher").parquet(f"{base}/bronze/comics")
    metrics["counts"]["bronze_rows"] = n_bronze
    for pub in ["DC", "Marvel"]:
        metrics["counts"][f"bronze_rows_{pub}"] = bronze.filter(F.col("publisher") == pub).count()

    # ------------------------------------------------------------------ SILVER
    with timed(metrics, "silver"):
        b = spark.read.parquet(f"{base}/bronze/comics")

        # Problème 1 : page_id n'est unique que par wiki -> collisions entre DC et Marvel
        quality["page_id_collisions_between_publishers"] = (
            b.groupBy("page_id").agg(F.countDistinct("publisher").alias("n"))
             .filter("n > 1").count())

        month_map = F.create_map(*[x for k, v in {**MONTHS, **MONTHS_ABBR}.items() for x in (F.lit(k), F.lit(v))])
        fa = F.trim(F.col("FIRST APPEARANCE"))
        dc_full = fa.rlike(r"^\d{4}, [A-Za-z]+$")
        dc_year_only = fa.rlike(r"^\d{4}$")
        mv_fmt = fa.rlike(r"^[A-Z][a-z]{2}-\d{2}$")

        s = (b
             .withColumn("character_id", F.concat_ws("_", F.lower("publisher"), F.col("page_id")))
             .withColumn("page_id", F.col("page_id").cast("int"))
             .withColumn("name", F.trim("name"))
             .withColumn("universe", F.when(F.col("name").rlike(UNIVERSE_RE),
                                            F.regexp_extract("name", UNIVERSE_RE, 1)))
             .withColumn("name_clean", F.trim(F.regexp_replace("name", UNIVERSE_RE, "")))
             .withColumn("urlslug", F.regexp_replace("urlslug", r"\\/", "/"))
             .withColumn("sex", F.when(F.col("SEX").isNull(), "Unknown")
                                 .when(F.col("SEX") == "Male Characters", "Male")
                                 .when(F.col("SEX") == "Female Characters", "Female")
                                 .otherwise("Other"))
             .withColumn("alignment", F.when(F.col("ALIGN").isNull(), "Unknown")
                                       .when(F.col("ALIGN") == "Reformed Criminals", "Good")
                                       .otherwise(F.regexp_replace("ALIGN", " Characters$", "")))
             .withColumn("identity", F.coalesce(F.regexp_replace("ID", " Identity$", ""), F.lit("Unknown")))
             .withColumn("is_alive", F.when(F.col("ALIVE") == "Living Characters", True)
                                      .when(F.col("ALIVE") == "Deceased Characters", False))
             .withColumn("gsm", F.regexp_replace("GSM", " Characters$", ""))
             .withColumn("appearances", F.col("APPEARANCES").cast("double").cast("int"))
             .withColumn("first_year", F.col("YEAR").cast("double").cast("int"))
             .withColumn("first_month",
                         F.when((F.col("publisher") == "DC") & dc_full,
                                month_map[F.regexp_extract(fa, r", ([A-Za-z]+)$", 1)])
                          .when((F.col("publisher") == "Marvel") & mv_fmt,
                                month_map[F.regexp_extract(fa, r"^([A-Z][a-z]{2})-", 1)]))
             .withColumn("fa_year_check",
                         F.when(dc_full | dc_year_only, F.regexp_extract(fa, r"^(\d{4})", 1).cast("int"))
                          .when(mv_fmt, F.regexp_extract(fa, r"-(\d{2})$", 1).cast("int")))
             )

        quality["missing_sex"] = s.filter(F.col("sex") == "Unknown").count()
        quality["missing_alignment"] = s.filter(F.col("alignment") == "Unknown").count()
        quality["reformed_criminals_mapped_to_good"] = b.filter(F.col("ALIGN") == "Reformed Criminals").count()
        quality["missing_first_year"] = s.filter(F.col("first_year").isNull()).count()
        quality["missing_appearances"] = s.filter(F.col("appearances").isNull()).count()
        quality["dc_first_appearance_year_only_no_month"] = s.filter((F.col("publisher") == "DC") & dc_year_only).count()
        quality["dc_first_appearance_holiday_month"] = s.filter(fa.endswith("Holiday")).count()
        quality["marvel_two_digit_year_format"] = s.filter((F.col("publisher") == "Marvel") & mv_fmt).count()
        quality["first_appearance_vs_year_mismatch"] = s.filter(
            F.col("first_year").isNotNull() & F.col("fa_year_check").isNotNull() &
            (((F.col("publisher") == "DC") & (F.col("fa_year_check") != F.col("first_year"))) |
             ((F.col("publisher") == "Marvel") & (F.col("fa_year_check") != F.col("first_year") % 100)))
        ).count()
        quality["escaped_slashes_in_urlslug"] = b.filter(F.col("urlslug").contains("\\/")).count()
        quality["names_with_universe_suffix"] = s.filter(F.col("universe").isNotNull()).count()

        silver = (s.dropDuplicates(["character_id"])
                  .select("character_id", "publisher", "page_id", "name", "name_clean", "universe", "urlslug",
                          "identity", "alignment", "sex", "gsm", "is_alive", "appearances",
                          "first_year", "first_month", "EYE", "HAIR", "_source_file", "_ingested_at", "_run_id")
                  .withColumnRenamed("EYE", "eye").withColumnRenamed("HAIR", "hair"))
        n_silver = silver.count()
        quality["duplicates_removed"] = n_bronze - n_silver
        silver.write.mode("overwrite").partitionBy("publisher").parquet(f"{base}/silver/characters")
    metrics["counts"]["silver_rows"] = n_silver

    # -------------------------------------------------------------------- GOLD
    with timed(metrics, "gold"):
        sv = spark.read.parquet(f"{base}/silver/characters")
        known = (sv.filter(F.col("first_year").isNotNull() & (F.col("sex") != "Unknown"))
                   .withColumn("decade", (F.floor(F.col("first_year") / 10) * 10).cast("int")))
        metrics["counts"]["gold1_excluded_rows_no_year_or_sex"] = n_silver - known.count()

        def share(df):
            return (df.agg(F.count("*").alias("n_characters"),
                           F.sum(F.when(F.col("sex") == "Female", 1).otherwise(0)).alias("n_female"),
                           F.sum(F.when(F.col("sex") == "Male", 1).otherwise(0)).alias("n_male"))
                      .withColumn("female_share_pct", F.round(F.col("n_female") * 100.0 / F.col("n_characters"), 2)))

        g1 = share(known.groupBy("publisher", "decade")).unionByName(
             share(known.groupBy("decade")).withColumn("publisher", F.lit("ALL")))
        g1 = g1.select("publisher", "decade", "n_characters", "n_female", "n_male", "female_share_pct") \
               .orderBy("publisher", "decade")
        g1.coalesce(1).write.mode("overwrite").parquet(f"{base}/gold/female_share_by_decade")
        g1.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{base}/gold/female_share_by_decade_csv")

        mf = sv.filter(F.col("sex").isin("Male", "Female"))
        g2 = (mf.groupBy("publisher", "sex")
                .agg(F.count("*").alias("n_characters"),
                     F.round(F.avg("appearances"), 2).alias("avg_appearances"),
                     F.round(F.avg(F.col("is_alive").cast("int")) * 100, 2).alias("alive_pct"),
                     F.sum(F.when(F.col("alignment") != "Unknown", 1).otherwise(0)).alias("n_known_alignment"),
                     F.sum(F.when(F.col("alignment") == "Bad", 1).otherwise(0)).alias("n_bad"),
                     F.sum(F.when(F.col("alignment") == "Good", 1).otherwise(0)).alias("n_good"))
                .withColumn("bad_pct", F.round(F.col("n_bad") * 100.0 / F.col("n_known_alignment"), 2))
                .withColumn("good_pct", F.round(F.col("n_good") * 100.0 / F.col("n_known_alignment"), 2))
                .orderBy("publisher", "sex"))
        g2.coalesce(1).write.mode("overwrite").parquet(f"{base}/gold/alignment_visibility_by_sex")
        g2.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{base}/gold/alignment_visibility_by_sex_csv")

    print("\n== GOLD 1 : part de personnages féminins créés par décennie")
    g1.show(40, truncate=False)
    print("== GOLD 2 : visibilité et alignement par sexe")
    g2.show(truncate=False)

    metrics["quality"] = quality
    metrics["timings_s"]["total"] = round(sum(metrics["timings_s"].values()), 2)
    print("== QUALITÉ :", json.dumps(quality, indent=2, ensure_ascii=False))
    print("== MÉTRIQUES :", json.dumps({k: v for k, v in metrics.items() if k != "quality"}, indent=2))
    payload = json.dumps(metrics, ensure_ascii=False)
    spark.createDataFrame([(payload,)], ["json"]).coalesce(1).write.mode("overwrite") \
         .text(f"{base}/run_logs/run_{run_id}")
    spark.createDataFrame([(payload,)], ["json"]).coalesce(1).write.mode("overwrite") \
         .text(f"{base}/run_logs/latest")
    if args.keep_ui_seconds:
        print(f"== Spark UI encore ouverte {args.keep_ui_seconds} s : {spark.sparkContext.uiWebUrl}")
        time.sleep(args.keep_ui_seconds)
    spark.stop()


if __name__ == "__main__":
    main()
