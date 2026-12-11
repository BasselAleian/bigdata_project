"""
Vérification INDÉPENDANTE d'un résultat Gold.

On recalcule la table gold `female_share_by_decade` avec un autre moteur (pandas),
directement à partir des CSV bruts, sans réutiliser une ligne du code Spark,
puis on compare cellule par cellule avec la sortie Gold produite par Spark.

Usage :
    python src/verify.py --raw data/verify/raw --gold data/verify/gold/female_share_by_decade
"""
import argparse
import glob
import sys

import pandas as pd


def expected_from_raw(raw_dir):
    parts = []
    for pub, f, ycol in [("DC", "dc-wikia-data.csv", "YEAR"), ("Marvel", "marvel-wikia-data.csv", "Year")]:
        path = glob.glob(f"{raw_dir}/**/{f}", recursive=True)[0]
        d = pd.read_csv(path, usecols=["page_id", "SEX", ycol]).rename(columns={ycol: "year"})
        d["publisher"] = pub
        parts.append(d)
    d = pd.concat(parts)
    d = d.drop_duplicates(subset=["publisher", "page_id"])
    d = d[d["year"].notna() & d["SEX"].notna()].copy()
    d["decade"] = (d["year"] // 10 * 10).astype(int)
    d["is_f"] = d["SEX"].eq("Female Characters")
    d["is_m"] = d["SEX"].eq("Male Characters")

    def agg(g):
        return g.agg(n_characters=("SEX", "size"), n_female=("is_f", "sum"), n_male=("is_m", "sum")).reset_index()

    by_pub = agg(d.groupby(["publisher", "decade"]))
    all_ = agg(d.groupby("decade")).assign(publisher="ALL")
    e = pd.concat([by_pub, all_], ignore_index=True)
    e["female_share_pct"] = (e["n_female"] * 100 / e["n_characters"]).round(2)
    return e


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True)
    ap.add_argument("--gold", required=True)
    a = ap.parse_args()

    exp = expected_from_raw(a.raw)
    files = glob.glob(f"{a.gold}/**/*.parquet", recursive=True)
    got = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)

    key = ["publisher", "decade"]
    m = exp.merge(got, on=key, how="outer", suffixes=("_pandas", "_spark"), indicator=True)
    errors = []
    if (m["_merge"] != "both").any():
        errors.append(f"Lignes présentes d'un seul côté : {m.loc[m['_merge'] != 'both', key].values.tolist()}")
    for c in ["n_characters", "n_female", "n_male"]:
        bad = m[m[f"{c}_pandas"] != m[f"{c}_spark"]]
        if len(bad):
            errors.append(f"{c} différent sur {len(bad)} lignes")
    bad = m[(m["female_share_pct_pandas"] - m["female_share_pct_spark"]).abs() > 0.01]
    if len(bad):
        errors.append(f"female_share_pct différent sur {len(bad)} lignes")

    show = m[key + ["n_characters_pandas", "n_characters_spark", "female_share_pct_pandas", "female_share_pct_spark"]]
    print(show.sort_values(key).to_string(index=False))
    print(f"\nLignes comparées : {len(m)} | cellules comparées : {len(m) * 4}")
    if errors:
        print("VERIFICATION : ÉCHEC\n - " + "\n - ".join(errors))
        sys.exit(1)
    print("VERIFICATION : OK — le résultat Gold Spark est identique au recalcul pandas indépendant.")


if __name__ == "__main__":
    main()
