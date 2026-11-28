"""DAG d'amélioration : conformité (codes postaux et CSP).

1. Codes postaux : une valeur qui n'a pas 5 chiffres est remplacée par le code
   déjà utilisé pour la même rue dans la même table, s'il est unique.
   Sinon (91000a, seule ligne de sa rue), elle est signalée et laissée telle quelle.
2. CSP de Paris : les libellés sont traduits en codes avec Correspondance_CSP.csv.
   Un libellé sans code (Etudiant, Retraitée) est signalé et laissé tel quel.

Les sources de data/ ne sont jamais modifiées : les corrections vont dans des
copies (data/ameliore/), avec la valeur d'origine dans <Colonne>_Origine.
Chaque correction est tracée dans data/ameliore/journal_corrections.csv, et le
bilan avant/après est lu par le tableau de bord.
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
SIGNALEMENTS = os.path.join(AMELIORE_DIR, "signalements_conformite.csv")
BILAN = os.path.join(DATA_DIR, "output", "audit_results", "amelioration", "bilan_conformite.csv")

DIMENSION = "Conformité"
FORMAT_CP = "'^[0-9][0-9][0-9][0-9][0-9]$'"  # 5 chiffres (sans accolades, à cause de .format).

# Code valide unique par rue, puis remplacement des codes invalides.
CODES_POSTAUX = f"""
    WITH Codes_Rue AS (
        SELECT UPPER(TRIM(Nom_Rue)) AS rue,
               MIN(TRIM(Code_Postal_Origine)) AS code,
               COUNT(DISTINCT TRIM(Code_Postal_Origine)) AS nb_codes
        FROM {{table}}
        WHERE TRIM(Code_Postal_Origine) RLIKE {FORMAT_CP}
        GROUP BY UPPER(TRIM(Nom_Rue))
    )
    SELECT t.*,
           CASE WHEN TRIM(t.Code_Postal_Origine) RLIKE {FORMAT_CP} THEN t.Code_Postal_Origine
                WHEN r.nb_codes = 1 THEN r.code
                ELSE t.Code_Postal_Origine END AS Nouvelle_Valeur
    FROM {{table}} t
    LEFT JOIN Codes_Rue r ON UPPER(TRIM(t.Nom_Rue)) = r.rue"""

# Libellé de Paris -> code ; sans correspondance, la valeur d'origine est gardée.
CSP_PARIS = """
    SELECT t.*, COALESCE(c.ID_CSP, t.CSP_Origine) AS Nouvelle_Valeur
    FROM Population_Paris t
    LEFT JOIN Correspondance_CSP c ON LOWER(TRIM(t.CSP_Origine)) = LOWER(TRIM(c.Libelle))"""

TAUX_CP = f"""
    SELECT ROUND(100 * AVG(CASE WHEN TRIM(Code_Postal) RLIKE {FORMAT_CP} THEN 1 ELSE 0 END), 2) AS taux
    FROM {{table}}"""
TAUX_CSP = """
    SELECT ROUND(100 * AVG(CASE WHEN r.code IS NOT NULL THEN 1 ELSE 0 END), 2) AS taux
    FROM {table} p
    LEFT JOIN (SELECT DISTINCT TRIM(ID_CSP) AS code FROM CSP) r ON TRIM(p.CSP) = r.code"""
HORS_REFERENTIEL = """
    SELECT p.ID_Personne, p.CSP FROM Population_Paris p
    LEFT ANTI JOIN CSP r ON TRIM(p.CSP) = TRIM(r.ID_CSP)"""

JOURNAL_COLONNES = ["Dimension", "Table", "Identifiant", "Colonne",
                    "Valeur_Origine", "Nouvelle_Valeur", "Regle"]


# --- Lecture et écriture des fichiers -----------------------------------------

def chemin_courant(table):
    """Copie corrigée si une amélioration l'a déjà produite, sinon la source."""
    copie = os.path.join(AMELIORE_DIR, f"{table}.csv")
    return copie if os.path.isfile(copie) else os.path.join(DATA_DIR, f"{table}.csv")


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


def corriger_colonne(spark, table, colonne, requete):
    """Remplace <colonne> par la Nouvelle_Valeur de <requete>, en gardant <colonne>_Origine.

    On repart toujours de <colonne>_Origine : relancer le DAG ne corrige pas deux fois.
    """
    colonnes = spark.table(table).columns
    if f"{colonne}_Origine" not in colonnes:
        spark.sql(f"SELECT *, {colonne} AS {colonne}_Origine FROM {table}").createOrReplaceTempView(table)
        colonnes = colonnes + [f"{colonne}_Origine"]
    spark.sql(requete).selectExpr(*[
        f"Nouvelle_Valeur AS `{c}`" if c == colonne else f"`{c}`" for c in colonnes
    ]).createOrReplaceTempView(table)


def ecrire_copie(spark, table):
    df = spark.table(table)
    ecrire_csv(os.path.join(AMELIORE_DIR, f"{table}.csv"), df.columns,
               [["" if v is None else v for v in l] for l in df.collect()])


def corrections(spark, table, colonne, identifiant, regle):
    """Lignes du journal : valeurs différentes de la valeur d'origine."""
    return [[table, l["id"], colonne, l["avant"], l["apres"], regle] for l in spark.sql(f"""
        SELECT {identifiant} AS id, {colonne}_Origine AS avant, {colonne} AS apres
        FROM {table} WHERE NOT ({colonne} <=> {colonne}_Origine)""").collect()]


def taux(spark, requete, table):
    return float(spark.sql(requete.format(table=table)).first()["taux"])


# --- Tâches -------------------------------------------------------------------

def corriger_codes_postaux():
    journal, bilan, signalements = [], [], []
    spark = SparkSession.builder.appName("DQ_Amelioration_Conformite_CP").master("local[2]").getOrCreate()
    try:
        for table in ("Consommation_Paris", "Consommation_Evry"):
            lire(spark, "Avant", os.path.join(DATA_DIR, f"{table}.csv"))
            avant = taux(spark, TAUX_CP, "Avant")
            lire(spark, table, chemin_courant(table))
            corriger_colonne(spark, table, "Code_Postal", CODES_POSTAUX.format(table=table))
            journal += corrections(spark, table, "Code_Postal", "ID_Adr",
                                   "Code valide déjà utilisé pour la même rue")
            signalements += [[table, l["ID_Adr"], "Code_Postal", l["Code_Postal"],
                              "Aucun code de référence pour cette rue : à valider"]
                             for l in spark.sql(f"SELECT ID_Adr, Code_Postal FROM {table} "
                                                f"WHERE NOT TRIM(Code_Postal) RLIKE {FORMAT_CP}").collect()]
            bilan.append(["Conformité de Code_Postal (%)", table, avant, taux(spark, TAUX_CP, table), 100.0])
            ecrire_copie(spark, table)
    finally:
        spark.stop()
    return {"journal": journal, "bilan": bilan, "signalements": signalements}


def corriger_csp_paris():
    spark = SparkSession.builder.appName("DQ_Amelioration_Conformite_CSP").master("local[2]").getOrCreate()
    try:
        lire(spark, "CSP", os.path.join(DATA_DIR, "CSP.csv"))
        lire(spark, "Correspondance_CSP", os.path.join(DATA_DIR, "Correspondance_CSP.csv"))
        lire(spark, "Avant", os.path.join(DATA_DIR, "Population_Paris.csv"))
        avant = taux(spark, TAUX_CSP, "Avant")
        lire(spark, "Population_Paris", chemin_courant("Population_Paris"))
        corriger_colonne(spark, "Population_Paris", "CSP", CSP_PARIS)
        journal = corrections(spark, "Population_Paris", "CSP", "ID_Personne",
                              "Libellé traduit par Correspondance_CSP")
        signalements = [["Population_Paris", l["ID_Personne"], "CSP", l["CSP"],
                         "Libellé absent du référentiel CSP : à valider"]
                        for l in spark.sql(HORS_REFERENTIEL).collect()]
        apres = taux(spark, TAUX_CSP, "Population_Paris")
        ecrire_copie(spark, "Population_Paris")
    finally:
        spark.stop()
    return {"journal": journal, "signalements": signalements,
            "bilan": [["Conformité de CSP (%)", "Population_Paris", avant, apres, 100.0]]}


def ecrire_resultats(**context):
    """Journal, signalements et bilan, écrits par une seule tâche."""
    ti = context["ti"]
    resultats = [ti.xcom_pull(task_ids="corriger_codes_postaux"),
                 ti.xcom_pull(task_ids="corriger_csp_paris")]

    # Journal commun aux améliorations : on remplace seulement les lignes de cette dimension.
    gardees = []
    if os.path.isfile(JOURNAL):
        with open(JOURNAL, encoding="utf-8", newline="") as fichier:
            gardees = [l for l in list(csv.reader(fichier, delimiter=";"))[1:] if l and l[0] != DIMENSION]
    ecrire_csv(JOURNAL, JOURNAL_COLONNES,
               gardees + [[DIMENSION] + e for r in resultats for e in r["journal"]])

    ecrire_csv(SIGNALEMENTS, ["Table", "Identifiant", "Colonne", "Valeur", "Motif"],
               [s for r in resultats for s in r["signalements"]])

    # Bilan : même format (séparateur virgule) que les CSV d'audit.
    ecrire_csv(BILAN, ["Dimension", "Mesure", "Table", "Avant", "Apres", "Objectif", "Atteint"],
               [[DIMENSION, mesure, table, avant, apres, f"{objectif:g}",
                 "Oui" if apres >= objectif else "Non"]
                for r in resultats for mesure, table, avant, apres, objectif in r["bilan"]],
               separateur=",")
    print(f"Bilan écrit : {BILAN}")


with DAG(
    dag_id="amelioration_conformite",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,  # Les tâches écrivent dans data/ameliore/ : l'une après l'autre.
    tags=["datascale", "amelioration", "conformite"],
    description="Codes postaux corrigés par rue, CSP de Paris traduites en codes",
) as dag:
    codes = PythonOperator(task_id="corriger_codes_postaux", python_callable=corriger_codes_postaux)
    csp = PythonOperator(task_id="corriger_csp_paris", python_callable=corriger_csp_paris)
    resultats = PythonOperator(task_id="ecrire_resultats", python_callable=ecrire_resultats)
    codes >> csp >> resultats
