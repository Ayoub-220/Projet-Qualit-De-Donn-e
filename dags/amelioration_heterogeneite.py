"""DAG d'amélioration : hétérogénéité des échelles.

Paris est en Wh, Évry en kWh. Ce DAG divise NB_KW_Jour de Paris par 1 000 dans la copie
corrigée data/ameliore/Consommation_Paris.csv, qui garde exactement le schéma de la source.
La conversion n'a lieu que si les deux villes ne sont pas à la même échelle (rapport des
médianes > 1 000) : relancer le DAG sur une copie déjà convertie ne divise pas deux fois.

Étapes : verifier_sources -> mesurer_avant -> corriger -> controler_schema
         -> ecrire_copies -> journaliser -> mesurer_apres -> ecrire_bilan
Les sources de data/ ne sont jamais modifiées.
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
TABLES = ("Consommation_Paris", "Consommation_Evry")
SEUIL_RATIO = 1000.0  # Facteur entre Wh et kWh.

# Texte "19403,56" -> nombre 19403.56.
NOMBRE = "CAST(REPLACE(TRIM({c}), ',', '.') AS DOUBLE)"

# DECIMAL évite l'écriture scientifique ; on garde la virgule décimale des sources.
CONVERSION = f"""
    SELECT t.*,
           CASE WHEN {NOMBRE.format(c='t.NB_KW_Jour')} IS NULL THEN t.NB_KW_Jour
                ELSE REPLACE(CAST(CAST({NOMBRE.format(c='t.NB_KW_Jour')} / 1000 AS DECIMAL(20, 9))
                                  AS STRING), '.', ',') END AS Nouvelle_Valeur
    FROM Consommation_Paris t"""

MEDIANE = """
    SELECT percentile_approx({nombre}, 0.5, 1000000) AS mediane
    FROM {table} WHERE {nombre} IS NOT NULL"""

JOURNAL_COLONNES = ["Dimension", "Table", "Identifiant", "Colonne",
                    "Valeur_Origine", "Nouvelle_Valeur", "Regle"]


# --- Lecture et écriture des fichiers -----------------------------------------

def chemin_source(table):
    return os.path.join(DATA_DIR, f"{table}.csv")


def chemin_courant(table):
    """Copie corrigée si une amélioration l'a déjà produite, sinon la source."""
    copie = os.path.join(AMELIORE_DIR, f"{table}.csv")
    return copie if os.path.isfile(copie) else chemin_source(table)


def entete(chemin):
    with open(chemin, encoding="utf-8-sig", newline="") as fichier:
        return [c.strip() for c in next(csv.reader(fichier, delimiter=";"), [])]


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


def dans_ordre(table, colonnes, lignes):
    """Remet les lignes dans l'ordre du fichier lu (Spark ne garantit pas l'ordre)."""
    identifiant = colonnes[0]  # ID_Adr, ID_Personne ou ID_CSP : première colonne des sources.
    with open(chemin_courant(table), encoding="utf-8-sig", newline="") as fichier:
        ordre = {l[identifiant]: i for i, l in enumerate(csv.DictReader(fichier, delimiter=";"))}
    return sorted(lignes, key=lambda l: ordre.get(l[0], len(ordre)))


def session(nom):
    return SparkSession.builder.appName(nom).master("local[2]").getOrCreate()


def rapport(spark, paris, evry):
    """Médiane de Paris / médiane d'Évry."""
    m = [spark.sql(MEDIANE.format(nombre=NOMBRE.format(c="NB_KW_Jour"), table=t)).first()["mediane"]
         for t in (paris, evry)]
    return m[0] / m[1]


# --- Tâches -------------------------------------------------------------------

def verifier_sources():
    """Les sources existent et contiennent les colonnes utilisées."""
    for table in TABLES:
        if not os.path.isfile(chemin_source(table)):
            raise FileNotFoundError(chemin_source(table))
        manquantes = {"ID_Adr", "NB_KW_Jour"} - set(entete(chemin_source(table)))
        if manquantes:
            raise ValueError(f"Colonnes absentes de {table} : {manquantes}")


def mesurer_avant():
    """Rapport des médianes sur les sources d'origine."""
    spark = session("DQ_Heterogeneite_Avant")
    try:
        lire(spark, "Paris", chemin_source("Consommation_Paris"))
        lire(spark, "Evry", chemin_source("Consommation_Evry"))
        return rapport(spark, "Paris", "Evry")
    finally:
        spark.stop()


def corriger():
    """Conversion de Paris en kWh, seulement si les villes ne sont pas à la même échelle."""
    spark = session("DQ_Heterogeneite_Correction")
    try:
        lire(spark, "Consommation_Paris", chemin_courant("Consommation_Paris"))
        lire(spark, "Consommation_Evry", chemin_courant("Consommation_Evry"))
        if rapport(spark, "Consommation_Paris", "Consommation_Evry") <= SEUIL_RATIO:
            print("Déjà à la même échelle : aucune conversion")
            return {"copies": {}, "journal": []}
        colonnes = spark.table("Consommation_Paris").columns
        spark.table("Consommation_Paris").createOrReplaceTempView("Avant_Conversion")
        # Même schéma que la source : NB_KW_Jour remplacé, aucune colonne ajoutée.
        spark.sql(CONVERSION).selectExpr(*[
            "Nouvelle_Valeur AS NB_KW_Jour" if c == "NB_KW_Jour" else f"`{c}`" for c in colonnes
        ]).createOrReplaceTempView("Consommation_Paris")
        journal = [["Consommation_Paris", l["ID_Adr"], "NB_KW_Jour", l["avant"], l["apres"],
                    "Wh -> kWh : division par 1 000"]
                   for l in spark.sql("""
                       SELECT a.ID_Adr, a.NB_KW_Jour AS avant, n.NB_KW_Jour AS apres
                       FROM Avant_Conversion a JOIN Consommation_Paris n ON a.ID_Adr = n.ID_Adr
                       WHERE NOT (a.NB_KW_Jour <=> n.NB_KW_Jour)""").collect()]
        df = spark.table("Consommation_Paris")
        lignes = [["" if v is None else v for v in l] for l in df.collect()]
        lignes = dans_ordre("Consommation_Paris", df.columns, lignes)
        return {"copies": {"Consommation_Paris": [df.columns, lignes]}, "journal": journal}
    finally:
        spark.stop()


def controler_schema(**context):
    """Chaque copie garde exactement les colonnes de sa source et son nombre de lignes."""
    resultat = context["ti"].xcom_pull(task_ids="corriger")
    for table, (colonnes, lignes) in resultat["copies"].items():
        source = entete(chemin_source(table))
        if colonnes != source:
            raise ValueError(f"Schéma modifié pour {table} : {colonnes} au lieu de {source}")
        with open(chemin_courant(table), encoding="utf-8-sig") as fichier:  # Copie lue par corriger.
            attendu = sum(1 for l in fichier if l.strip()) - 1
        if len(lignes) != attendu:
            raise ValueError(f"{table} : {len(lignes)} lignes au lieu de {attendu}")
    print(f"Schéma conforme : {list(resultat['copies']) or 'aucune copie modifiée'}")


def ecrire_copies(**context):
    for table, (colonnes, lignes) in context["ti"].xcom_pull(task_ids="corriger")["copies"].items():
        ecrire_csv(os.path.join(AMELIORE_DIR, f"{table}.csv"), colonnes, lignes)
        print(f"Copie écrite : {table} ({len(lignes)} lignes)")


def journaliser(**context):
    """Ajoute les corrections au journal commun, sans doublon (relance sans effet)."""
    existantes = []
    if os.path.isfile(JOURNAL):
        with open(JOURNAL, encoding="utf-8", newline="") as fichier:
            existantes = [l for l in list(csv.reader(fichier, delimiter=";"))[1:] if l]
    deja = {tuple(l) for l in existantes}
    nouvelles = [[DIMENSION] + ["" if v is None else str(v) for v in e]
                 for e in context["ti"].xcom_pull(task_ids="corriger")["journal"]]
    ecrire_csv(JOURNAL, JOURNAL_COLONNES, existantes + [l for l in nouvelles if tuple(l) not in deja])
    print(f"{len(nouvelles)} correction(s) journalisée(s)")


def mesurer_apres():
    """Rapport des médianes sur les copies corrigées."""
    spark = session("DQ_Heterogeneite_Apres")
    try:
        lire(spark, "Paris", chemin_courant("Consommation_Paris"))
        lire(spark, "Evry", chemin_courant("Consommation_Evry"))
        return rapport(spark, "Paris", "Evry")
    finally:
        spark.stop()


def ecrire_bilan(**context):
    """Bilan avant/après, même format (séparateur virgule) que les CSV d'audit."""
    avant = context["ti"].xcom_pull(task_ids="mesurer_avant")
    apres = context["ti"].xcom_pull(task_ids="mesurer_apres")
    meme = lambda r: "Oui" if max(r, 1 / r) <= SEUIL_RATIO else "Non"
    tables = "Consommation_Paris;Consommation_Evry"
    ecrire_csv(BILAN, ["Dimension", "Mesure", "Table", "Avant", "Apres", "Objectif", "Atteint"], [
        [DIMENSION, "Rapport des médianes Paris / Évry", tables,
         round(avant, 2), round(apres, 2), f"<= {SEUIL_RATIO:g}", meme(apres)],
        [DIMENSION, "Même échelle Paris / Évry", tables, meme(avant), meme(apres), "Oui", meme(apres)],
    ], separateur=",")
    print(f"Rapport des médianes : {avant:.2f} avant, {apres:.2f} après")


with DAG(
    dag_id="amelioration_heterogeneite",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["datascale", "amelioration", "heterogeneite"],
    description="Conversion de Paris en kWh et bilan du rapport des médianes",
) as dag:
    etapes = [PythonOperator(task_id=f.__name__, python_callable=f) for f in (
        verifier_sources, mesurer_avant, corriger, controler_schema,
        ecrire_copies, journaliser, mesurer_apres, ecrire_bilan)]
    for amont, aval in zip(etapes, etapes[1:]):
        amont >> aval
