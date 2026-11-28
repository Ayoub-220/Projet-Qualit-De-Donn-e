from datetime import datetime
import csv
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession

DATA_DIR = "/opt/airflow/dags/data"
AMELIORE_DIR = os.path.join(DATA_DIR, "ameliore")
JOURNAL = os.path.join(AMELIORE_DIR, "journal_corrections.csv")
A_TRANSMETTRE = os.path.join(AMELIORE_DIR, "a_transmettre_completude.csv")
TRANSPARENCE = os.path.join(AMELIORE_DIR, "transparence_moyennes_iris.csv")
BILAN = os.path.join(DATA_DIR, "output", "audit_results", "amelioration", "bilan_completude.csv")

DIMENSION = "Complétude"
SEUIL_ALERTE = 80.0  # % : en dessous, l'attribut est en alerte.

# Attributs clés : (table, identifiant, attribut). Mêmes attributs que l'audit.
ATTRIBUTS = [
    ("Consommation_Paris", "ID_Adr", "NB_KW_Jour"),
    ("Consommation_Paris", "ID_Adr", "ID_Adr"),
    ("Consommation_Evry", "ID_Adr", "NB_KW_Jour"),
    ("Consommation_Evry", "ID_Adr", "ID_Adr"),
    ("Population_Paris", "ID_Personne", "Adresse"),
    ("Population_Evry", "ID_Personne", "Adresse"),
    ("CSP", "ID_CSP", "Salair_Moyen"),
]
# Rattachement rue -> IRIS : mêmes règles que l'ETL.
JOINTURES = {
    "Paris": "LOWER(TRIM(c.Nom_Rue)) = LOWER(TRIM(i.ID_Rue)) AND i.ID_Ville = 'Paris'",
    "Evry": "LOWER(TRIM(c.Nom_Rue)) LIKE ('% ' || LOWER(TRIM(i.ID_Rue))) "
            "AND i.ID_Ville = 'Evry-Courcouronnes'",
}
JOURNAL_COLONNES = ["Dimension", "Table", "Identifiant", "Colonne",
                    "Valeur_Origine", "Nouvelle_Valeur", "Regle"]


def absent(colonne):
    """Même règle que l'audit : NULL, vide, nan, null ou none."""
    return f"({colonne} IS NULL OR TRIM({colonne}) = '' OR LOWER(TRIM({colonne})) IN ('nan', 'null', 'none'))"


def nombre(colonne):
    """Texte "19,66" -> 19.66 ; valeur manquante -> NULL."""
    return f"CASE WHEN {absent(colonne)} THEN NULL ELSE CAST(REPLACE(TRIM({colonne}), ',', '.') AS DOUBLE) END"


def montant(colonne):
    """Texte "16 800" -> 16800.0 ; texte sans chiffre (« Non applicable ») -> NULL."""
    return f"CAST(NULLIF(REPLACE(REGEXP_REPLACE({colonne}, '[^0-9,]', ''), ',', '.'), '') AS DOUBLE)"


# 1. Consommations : médiane de la rue, sinon de l'IRIS, sinon de la ville.
IMPUTATION_CONSO = f"""
    WITH Compteurs AS (
        SELECT c.ID_Adr, LOWER(TRIM(c.Nom_Rue)) AS rue, MIN(i.ID_IRIS) AS iris,
               {nombre('MIN(c.NB_KW_Jour)')} AS kw
        FROM {{table}} c LEFT JOIN IRIS i ON {{jointure}}
        GROUP BY c.ID_Adr, LOWER(TRIM(c.Nom_Rue))
    ),
    Par_Rue AS (SELECT rue, percentile_approx(kw, 0.5, 100000) AS m FROM Compteurs WHERE kw IS NOT NULL GROUP BY rue),
    Par_Iris AS (SELECT iris, percentile_approx(kw, 0.5, 100000) AS m FROM Compteurs WHERE kw IS NOT NULL GROUP BY iris),
    Ville AS (SELECT percentile_approx(kw, 0.5, 100000) AS m FROM Compteurs WHERE kw IS NOT NULL),
    Estimation AS (
        SELECT c.ID_Adr, c.kw, COALESCE(r.m, i.m, v.m) AS estimee,
               CASE WHEN r.m IS NOT NULL THEN 'Médiane de la rue'
                    WHEN i.m IS NOT NULL THEN 'Médiane du même IRIS'
                    ELSE 'Médiane de la ville' END AS methode
        FROM Compteurs c
        LEFT JOIN Par_Rue r ON c.rue = r.rue
        LEFT JOIN Par_Iris i ON c.iris = i.iris
        CROSS JOIN Ville v
    )
    SELECT t.*,
           CASE WHEN e.kw IS NOT NULL OR e.estimee IS NULL THEN t.NB_KW_Jour
                ELSE REPLACE(CAST(CAST(e.estimee AS DECIMAL(20, 9)) AS STRING), '.', ',') END AS Nouvelle_Valeur,
           e.methode AS Regle
    FROM {{table}} t JOIN Estimation e ON t.ID_Adr = e.ID_Adr"""

# 2. Salaires : milieu de l'intervalle x rapport médian « moyen / milieu » des CSP connues.
IMPUTATION_SALAIRE = f"""
    WITH Salaires AS (
        SELECT t.*, {montant('t.Salair_Moyen')} AS moyen,
               ({montant('t.Salaire_Min')} + {montant('t.Salaire_Max')}) / 2 AS milieu
        FROM CSP t
    ),
    Rapport AS (SELECT percentile_approx(moyen / milieu, 0.5, 100000) AS r
                FROM Salaires WHERE moyen IS NOT NULL AND milieu IS NOT NULL)
    SELECT s.*,
           CASE WHEN NOT {absent('s.Salair_Moyen')} OR s.milieu IS NULL THEN s.Salair_Moyen
                ELSE CAST(CAST(ROUND(r.r * s.milieu) AS INT) AS STRING) END AS Nouvelle_Valeur,
           'Milieu min/max x rapport médian des autres CSP' AS Regle
    FROM Salaires s CROSS JOIN Rapport r"""

TAUX = "SELECT ROUND(100 * AVG(CASE WHEN {absent} THEN 0 ELSE 1 END), 2) AS taux FROM {table}"

# Transparence : une seule écriture par IRIS (AGUADO = Aguado), comme l'ETL.
IRIS_HARMONISE = """
    SELECT ID_Rue, ID_Ville,
           MAX(TRIM(ID_IRIS)) OVER (PARTITION BY LOWER(TRIM(ID_IRIS))) AS ID_IRIS
    FROM IRIS_Brut"""
MOYENNES_IRIS = """
    SELECT 'Consommation_IRIS_{ville}' AS table_cible, i.ID_IRIS AS iris,
           COUNT(*) AS compteurs,
           SUM(CASE WHEN {absent_source} THEN 0 ELSE 1 END) AS mesures,
           SUM(CASE WHEN {absent_source} AND NOT {absent_copie} THEN 1 ELSE 0 END) AS estimes,
           SUM(CASE WHEN {absent_copie} THEN 1 ELSE 0 END) AS manquants
    FROM Consommation_{ville} c
    JOIN Source_{ville} s ON c.ID_Adr = s.ID_Adr
    JOIN IRIS i ON {jointure}
    GROUP BY i.ID_IRIS"""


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
    # Copie laissée par une version précédente (ex. colonne Code_Postal_Origine) :
    # on ne garde que les colonnes de la source, dans son ordre.
    if os.path.dirname(os.path.abspath(chemin)) == os.path.abspath(AMELIORE_DIR):
        source = entete(chemin_source(os.path.splitext(os.path.basename(chemin))[0]))
        df = df.select(*[c for c in source if c in df.columns])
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


def mesurer(chemin):
    """Taux de complétude de chaque attribut clé, pour une version des tables."""
    spark = session("DQ_Completude_Mesure")
    try:
        taux = {}
        for table, _, attribut in ATTRIBUTS:
            lire(spark, table, chemin(table))
            taux[f"{table}.{attribut}"] = float(
                spark.sql(TAUX.format(absent=absent(attribut), table=table)).first()["taux"])
        return taux
    finally:
        spark.stop()


def estimer(spark, table, colonne, identifiant, requete):
    """Remplit les valeurs manquantes de <colonne> ; renvoie la copie et les lignes du journal."""
    colonnes = spark.table(table).columns
    spark.sql(requete).createOrReplaceTempView("Corrections")
    journal = [[table, l[identifiant], colonne, l[colonne], l["Nouvelle_Valeur"], l["Regle"]]
               for l in spark.sql(f"SELECT * FROM Corrections "
                                  f"WHERE NOT ({colonne} <=> Nouvelle_Valeur)").collect()]
    # Même schéma que la source : la colonne est remplacée, aucune colonne ajoutée.
    spark.table("Corrections").selectExpr(*[
        f"Nouvelle_Valeur AS `{c}`" if c == colonne else f"`{c}`" for c in colonnes
    ]).createOrReplaceTempView(table)
    df = spark.table(table)
    return [df.columns, dans_ordre(table, df.columns,
                                   [["" if v is None else v for v in l] for l in df.collect()])], journal


# --- Tâches -------------------------------------------------------------------

def verifier_sources():
    """Les sources existent et contiennent les colonnes utilisées."""
    utiles = {}
    for table, identifiant, attribut in ATTRIBUTS:
        utiles.setdefault(table, set()).update({identifiant, attribut})
    utiles["IRIS"] = {"ID_Rue", "ID_Ville", "ID_IRIS"}
    utiles["CSP"].update({"Salaire_Min", "Salaire_Max"})
    for table, colonnes in utiles.items():
        if not os.path.isfile(chemin_source(table)):
            raise FileNotFoundError(chemin_source(table))
        manquantes = colonnes - set(entete(chemin_source(table)))
        if manquantes:
            raise ValueError(f"Colonnes absentes de {table} : {manquantes}")


def mesurer_avant():
    return mesurer(chemin_source)


def corriger():
    """Consommations et salaires manquants estimés ; adresses laissées vides."""
    copies, journal = {}, []
    spark = session("DQ_Completude_Correction")
    try:
        lire(spark, "IRIS", chemin_courant("IRIS"))
        for ville, jointure in JOINTURES.items():
            table = f"Consommation_{ville}"
            lire(spark, table, chemin_courant(table))
            copies[table], lignes = estimer(spark, table, "NB_KW_Jour", "ID_Adr",
                                            IMPUTATION_CONSO.format(table=table, jointure=jointure))
            journal += lignes
        lire(spark, "CSP", chemin_courant("CSP"))
        copies["CSP"], lignes = estimer(spark, "CSP", "Salair_Moyen", "ID_CSP", IMPUTATION_SALAIRE)
        journal += lignes
    finally:
        spark.stop()
    return {"copies": copies, "journal": journal}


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
    print(f"Schéma conforme : {list(resultat['copies'])}")


def ecrire_copies(**context):
    for table, (colonnes, lignes) in context["ti"].xcom_pull(task_ids="corriger")["copies"].items():
        ecrire_csv(os.path.join(AMELIORE_DIR, f"{table}.csv"), colonnes, lignes)
        print(f"Copie écrite : {table} ({len(lignes)} lignes)")


def journaliser(**context):
    """Journal commun (ajout sans doublon), liste pour la source et transparence par IRIS."""
    existantes = []
    if os.path.isfile(JOURNAL):
        with open(JOURNAL, encoding="utf-8", newline="") as fichier:
            existantes = [l for l in list(csv.reader(fichier, delimiter=";"))[1:] if l]
    deja = {tuple(l) for l in existantes}
    nouvelles = [[DIMENSION] + ["" if v is None else str(v) for v in e]
                 for e in context["ti"].xcom_pull(task_ids="corriger")["journal"]]
    ecrire_csv(JOURNAL, JOURNAL_COLONNES, existantes + [l for l in nouvelles if tuple(l) not in deja])

    # Valeur manquante à la source : estimée dans la copie (à confirmer) ou toujours vide (à demander).
    a_transmettre, transparence = [], []
    spark = session("DQ_Completude_Transparence")
    try:
        for table, identifiant, attribut in ATTRIBUTS:
            lire(spark, "Source", chemin_source(table))
            lire(spark, "Copie", chemin_courant(table))
            a_transmettre += [[table, l["id"], attribut,
                               "Valeur à demander à la source" if l["vide"]
                               else "Valeur estimée : à confirmer par la source"]
                              for l in spark.sql(f"""
                                  SELECT s.{identifiant} AS id, {absent('c.' + attribut)} AS vide
                                  FROM Source s LEFT JOIN Copie c ON s.{identifiant} = c.{identifiant}
                                  WHERE {absent('s.' + attribut)}""").collect()]
        lire(spark, "IRIS_Brut", chemin_courant("IRIS"))
        spark.sql(IRIS_HARMONISE).createOrReplaceTempView("IRIS")
        for ville, jointure in JOINTURES.items():
            lire(spark, f"Consommation_{ville}", chemin_courant(f"Consommation_{ville}"))
            lire(spark, f"Source_{ville}", chemin_source(f"Consommation_{ville}"))
            transparence += [list(l) for l in spark.sql(MOYENNES_IRIS.format(
                ville=ville, jointure=jointure, absent_source=absent("s.NB_KW_Jour"),
                absent_copie=absent("c.NB_KW_Jour"))).collect()]
    finally:
        spark.stop()
    ecrire_csv(A_TRANSMETTRE, ["Table", "Identifiant", "Attribut", "Action"], a_transmettre)
    ecrire_csv(TRANSPARENCE, ["Table_Cible", "ID_IRIS", "Compteurs", "Mesures", "Estimes", "Manquants"],
               transparence)
    print(f"{len(nouvelles)} estimation(s), {len(a_transmettre)} valeur(s) manquantes à la source")


def mesurer_apres():
    return mesurer(chemin_courant)


def ecrire_bilan(**context):
    """Bilan avant/après, même format (séparateur virgule) que les CSV d'audit."""
    avant = context["ti"].xcom_pull(task_ids="mesurer_avant")
    apres = context["ti"].xcom_pull(task_ids="mesurer_apres")
    ecrire_csv(BILAN, ["Dimension", "Mesure", "Table", "Avant", "Apres", "Objectif", "Atteint"],
               [[DIMENSION, f"Complétude de {attribut} (%)", table, avant[f"{table}.{attribut}"],
                 apres[f"{table}.{attribut}"], f">= {SEUIL_ALERTE:g}",
                 "Oui" if apres[f"{table}.{attribut}"] >= SEUIL_ALERTE else "Non"]
                for table, _, attribut in ATTRIBUTS], separateur=",")
    print(f"Bilan écrit : {BILAN}")


with DAG(
    dag_id="amelioration_completude",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["datascale", "amelioration", "completude"],
    description="Consommations et salaires manquants estimés par médiane, transparence, bilan",
) as dag:
    etapes = [PythonOperator(task_id=f.__name__, python_callable=f) for f in (
        verifier_sources, mesurer_avant, corriger, controler_schema,
        ecrire_copies, journaliser, mesurer_apres, ecrire_bilan)]
    for amont, aval in zip(etapes, etapes[1:]):
        amont >> aval
