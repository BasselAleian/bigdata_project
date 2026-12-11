# Comics & parité : pipeline Big Data sur Onyxia

**Auteurs** : NOM1 Prénom1 (Bassel) · NOM2 Prénom2 (Ayoub) — groupe GrXX

## Prérequis
- Un compte Onyxia et un service **Jupyter-pyspark** (ou **Vscode-pyspark**) lancé depuis le catalogue : il fournit Spark 3.5 (executors en pods Kubernetes), Python 3, `mc` (client S3 déjà configuré sur l'alias `s3`) et `kubectl`.
- `pip install duckdb` (seule dépendance absente de l'image, utilisée uniquement par le benchmark).

## Dataset
- **Nom** : FiveThirtyEight — *Comic Characters* (Marvel Wikia + DC Wikia), 2 fichiers CSV.
- **URL** : https://github.com/fivethirtyeight/data/tree/master/comic-characters
- **Licence** : Creative Commons Attribution 4.0 (CC BY 4.0).
- **Téléchargé le** : 11/12/2026 (fichiers figés depuis 2014, empreintes SHA-256 vérifiées par `src/01_download.sh`).
- **Taille brute** : 3,35 Mo (3 512 221 octets) — `dc-wikia-data.csv` 1 105 600 o (6 896 lignes) + `marvel-wikia-data.csv` 2 406 621 o (16 376 lignes).

## Problématique
La part de personnages féminins créés par Marvel et DC a-t-elle progressé décennie après décennie depuis 1940 ? Les personnages féminins sont-ils aussi visibles (nombre d'apparitions) et aussi souvent « méchants » que les personnages masculins ?

## Chemins S3 (bucket = identifiant Onyxia)
| Zone | Chemin |
|---|---|
| Brut (raw) | `s3://<BUCKET>/bigdata_project/raw/comics/publisher={dc,marvel}/*.csv` |
| Bronze (Parquet + métadonnées d'ingestion) | `s3://<BUCKET>/bigdata_project/bronze/comics/publisher=*/` |
| Silver (nettoyé, typé) | `s3://<BUCKET>/bigdata_project/silver/characters/publisher=*/` |
| Gold (réponses) | `s3://<BUCKET>/bigdata_project/gold/{female_share_by_decade, alignment_visibility_by_sex}[_csv]/` |
| Journaux d'exécution | `s3://<BUCKET>/bigdata_project/run_logs/{latest, run_<horodatage>}/` |

## Reproduction
```bash
git clone https://github.com/BasselAleian/bigdata_project.git && cd bigdata_project
export BUCKET=<votre_identifiant_onyxia>     # vérifier : mc ls s3/$BUCKET
pip install -q duckdb
bash src/run_all.sh                           # ou étape par étape :
bash src/01_download.sh      # télécharge les 2 CSV + vérifie SHA-256 → data/raw/
bash src/02_upload_raw.sh    # dépose le brut sur S3 (zone raw)
bash src/03_run_pipeline.sh  # Spark : raw → bronze → silver → gold (+ trace des pods k8s)
bash src/04_verify.sh        # vérification indépendante : pandas recalcule le gold depuis le brut
bash src/05_benchmark.sh     # alternatives mesurées : pandas, DuckDB, Spark, Parquet, simulation ×100
bash src/06_show_results.sh  # contenu du bucket + tables gold
```
- **Rejouer / reprendre** : chaque étape est idempotente (écriture en `overwrite`, `mc cp` écrase) ; on peut relancer n'importe quelle étape seule, dans l'ordre ci-dessus.
- **Garder la Spark UI pour une capture** : `KEEP_UI=120 bash src/03_run_pipeline.sh`.
- **Jeton S3 expiré** (`403` / `ExpiredToken`) : redémarrer le service Onyxia ou recharger les identifiants (*Mon compte → Connexion au stockage*), puis relancer l'étape.
- **Test hors Onyxia** : `python src/pipeline.py --base file://$PWD/data --master "local[*]"` après avoir copié le brut dans `data/raw/comics/publisher=*/`.
- Journaux locaux : `logs/` ; preuves d'exécution : `evidence/` ; pod Spark executor exporté : `k8s/`.
