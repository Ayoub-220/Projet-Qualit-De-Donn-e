"""DAG d'amélioration : hétérogénéité des échelles.

Paris est en Wh, Évry en kWh. Ce DAG :
  1. divise NB_KW_Jour de Paris par 1 000 dans une copie corrigée
     (data/ameliore/Consommation_Paris.csv), en gardant la valeur d'origine
     dans NB_KW_Jour_Origine ;
  2. trace chaque correction dans data/ameliore/journal_corrections.csv ;
  3. compare le rapport des médianes Paris / Évry avant et après, et écrit le bilan
     lu par le tableau de bord.

Les sources de data/ ne sont jamais modifiées. Si la copie corrigée existe déjà
(par exemple après amelioration_conformite), on repart d'elle.
"""
from datetime import datetime
import csv
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession

DATA_DIR = "/opt/airflow/dags/data"
AMELIORE_DIR = os.path.join(DATA_DIR, "ameliore")
JOURNAL = os.path.join(AMELIORE_DIR, "journal_corrections.csv")
BILAN = os.path.join(DATA_DIR, "output", "audit_results", "amelioration", "bilan_heterogeneite.csv")

DIMENSION = "Hétérogénéité"
SEUIL_RATIO = 1000.0  # Facteur entre Wh et kWh.

# Texte "19403,56" -> nombre 19403.56.
NOMBRE = "CAST(REPLACE(TRIM({c}), ',', '.') AS DOUBLE)"

# On repart toujours de la valeur d'origine : relancer le DAG ne divise pas deux fois.
# DECIMAL évite l'écriture scientifique ; on garde la virgule décimale des sources.
CONVERSION = f"""
    SELECT *,
           REPLACE(CAST(CAST({NOMBRE.format(c='NB_KW_Jour_Origine')} / 1000 AS DECIMAL(20, 9))
                        AS STRING), '.', ',') AS NB_KW_Jour_Converti
    FROM Consommation_Paris"""

MEDIANE = """
    SELECT percentile_approx({nombre}, 0.5, 1000000) AS mediane
    FROM {table} WHERE {nombre} IS NOT NULL"""

JOURNAL_COLONNES = ["Dimension", "Table", "Identifiant", "Colonne",
                    "Valeur_Origine", "Nouvelle_Valeur", "Regle"]


# --- Lecture et écriture des fichiers -----------------------------------------

def lire(spark, vue, chemin):
    """Charge un CSV des sources (séparateur ;) tout en texte, comme vue SQL."""
    df = (spark.read.option("header", True).option("sep", ";")
          .option("inferSchema", False).option("encoding", "UTF-8").csv(chemin))
    for ancien in df.columns:
        nouveau = ancien.replace("﻿", "").strip()
        if nouveau != ancien:
            df = df.withColumnRenamed(ancien, nouveau)
    df.createOrReplaceTempView(vue)


def ecrire_csv(chemin, colonnes, lignes, separateur=";"):
    """Écrit un fichier temporaire puis le renomme : jamais de CSV à moitié écrit."""
    os.makedirs(os.path.dirname(chemin), exist_ok=True)
    temporaire = chemin + ".tmp"
    with open(temporaire, "w", encoding="utf-8", newline="") as fichier:
        ecriture = csv.writer(fichier, delimiter=separateur)
        ecriture.writerow(colonnes)
        ecriture.writerows(lignes)
    os.replace(temporaire, chemin)


def journaliser(entrees):
    """Remplace les lignes de cette dimension dans le journal commun aux améliorations."""
    gardees = []
    if os.path.isfile(JOURNAL):
        with open(JOURNAL, encoding="utf-8", newline="") as fichier:
            gardees = [l for l in list(csv.reader(fichier, delimiter=";"))[1:] if l and l[0] != DIMENSION]
    ecrire_csv(JOURNAL, JOURNAL_COLONNES, gardees + [[DIMENSION] + list(e) for e in entrees])


# --- Tâches -------------------------------------------------------------------

def mediane(spark, table):
    return spark.sql(MEDIANE.format(nombre=NOMBRE.format(c="NB_KW_Jour"), table=table)).first()["mediane"]


def rapport(spark, paris, evry):
    """Plus grande médiane / plus petite : toujours >= 1, quel que soit le sens."""
    mp, me = mediane(spark, paris), mediane(spark, evry)
    return max(mp, me) / min(mp, me)


def convertir_paris():
    """Divise la consommation de Paris par 1 000 et mesure le rapport avant/après."""
    copie_paris = os.path.join(AMELIORE_DIR, "Consommation_Paris.csv")
    copie_evry = os.path.join(AMELIORE_DIR, "Consommation_Evry.csv")
    spark = (SparkSession.builder.appName("DQ_Amelioration_Heterogeneite")
             .master("local[2]").getOrCreate())
    try:
        # Avant : les sources d'origine.
        lire(spark, "Paris_Avant", os.path.join(DATA_DIR, "Consommation_Paris.csv"))
        lire(spark, "Evry_Avant", os.path.join(DATA_DIR, "Consommation_Evry.csv"))
        avant = rapport(spark, "Paris_Avant", "Evry_Avant")

        # Version la plus récente : copie corrigée si elle existe, sinon la source.
        lire(spark, "Consommation_Paris", copie_paris if os.path.isfile(copie_paris)
             else os.path.join(DATA_DIR, "Consommation_Paris.csv"))
        lire(spark, "Consommation_Evry", copie_evry if os.path.isfile(copie_evry)
             else os.path.join(DATA_DIR, "Consommation_Evry.csv"))

        # Première correction : on sauvegarde la valeur d'origine.
        colonnes = spark.table("Consommation_Paris").columns
        if "NB_KW_Jour_Origine" not in colonnes:
            spark.sql("SELECT *, NB_KW_Jour AS NB_KW_Jour_Origine FROM Consommation_Paris") \
                 .createOrReplaceTempView("Consommation_Paris")
            colonnes = colonnes + ["NB_KW_Jour_Origine"]
        # Même ordre de colonnes, NB_KW_Jour remplacé par la valeur convertie.
        spark.sql(CONVERSION).selectExpr(*[
            "NB_KW_Jour_Converti AS NB_KW_Jour" if c == "NB_KW_Jour" else f"`{c}`" for c in colonnes
        ]).createOrReplaceTempView("Consommation_Paris")
        apres = rapport(spark, "Consommation_Paris", "Consommation_Evry")

        df = spark.table("Consommation_Paris")
        noms, lignes = df.columns, df.collect()
    finally:
        spark.stop()

    ecrire_csv(copie_paris, noms, [["" if v is None else v for v in l] for l in lignes])
    journaliser([("Consommation_Paris", l["ID_Adr"], "NB_KW_Jour", l["NB_KW_Jour_Origine"],
                  l["NB_KW_Jour"], "Wh -> kWh : division par 1 000")
                 for l in lignes if l["NB_KW_Jour_Origine"] is not None])
    print(f"Rapport des médianes : {avant:.2f} avant, {apres:.2f} après")
    return {"avant": avant, "apres": apres}


def ecrire_bilan(**context):
    """Bilan avant/après, même format (séparateur virgule) que les CSV d'audit."""
    mesure = context["ti"].xcom_pull(task_ids="convertir_paris")
    avant, apres = mesure["avant"], mesure["apres"]
    meme = lambda r: "Oui" if r <= SEUIL_RATIO else "Non"
    tables = "Consommation_Paris;Consommation_Evry"
    ecrire_csv(BILAN, ["Dimension", "Mesure", "Table", "Avant", "Apres", "Objectif", "Atteint"], [
        [DIMENSION, "Rapport des médianes Paris / Évry", tables,
         round(avant, 2), round(apres, 2), f"<= {SEUIL_RATIO:g}", meme(apres)],
        [DIMENSION, "Même échelle Paris / Évry", tables, meme(avant), meme(apres), "Oui", meme(apres)],
    ], separateur=",")
    print(f"Bilan écrit : {BILAN}")


with DAG(
    dag_id="amelioration_heterogeneite",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["datascale", "amelioration", "heterogeneite"],
    description="Conversion de Paris en kWh et bilan du rapport des médianes",
) as dag:
    conversion = PythonOperator(task_id="convertir_paris", python_callable=convertir_paris)
    bilan = PythonOperator(task_id="ecrire_bilan", python_callable=ecrire_bilan)
    conversion >> bilan
