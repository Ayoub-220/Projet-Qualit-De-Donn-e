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
CONSOMMATIONS = ("Consommation_Paris", "Consommation_Evry")
COLONNES_UTILES = {
    "Consommation_Paris": {"ID_Adr", "Nom_Rue", "Code_Postal"},
    "Consommation_Evry": {"ID_Adr", "Nom_Rue", "Code_Postal"},
    "Population_Paris": {"ID_Personne", "CSP"},
    "CSP": {"ID_CSP", "Desc", "Salair_Moyen", "Salaire_Min", "Salaire_Max"},
    "Correspondance_CSP": {"Libelle", "ID_CSP"},
}
FORMAT_CP = "'^[0-9][0-9][0-9][0-9][0-9]$'"  # 5 chiffres (sans accolades, à cause de .format).
CHIFFRES_CP = "SUBSTRING(REGEXP_REPLACE(TRIM(t.Code_Postal), '[^0-9]', ''), 1, 5)"

CODES_POSTAUX = f"""
    WITH Codes_Valides AS (
        SELECT DISTINCT TRIM(Code_Postal) AS code FROM {{table}} WHERE TRIM(Code_Postal) RLIKE {FORMAT_CP}
    ),
    Codes_Rue AS (
        SELECT UPPER(TRIM(Nom_Rue)) AS rue, MIN(TRIM(Code_Postal)) AS code,
               COUNT(DISTINCT TRIM(Code_Postal)) AS nb_codes
        FROM {{table}} WHERE TRIM(Code_Postal) RLIKE {FORMAT_CP}
        GROUP BY UPPER(TRIM(Nom_Rue))
    ),
    Code_Ville AS (SELECT MIN(code) AS code, COUNT(*) AS nb_codes FROM Codes_Valides)
    SELECT t.*,
           CASE WHEN TRIM(t.Code_Postal) RLIKE {FORMAT_CP} THEN t.Code_Postal
                WHEN k.code IS NOT NULL THEN k.code
                WHEN r.nb_codes = 1 THEN r.code
                WHEN v.nb_codes = 1 THEN v.code
                ELSE t.Code_Postal END AS Nouvelle_Valeur,
           CASE WHEN k.code IS NOT NULL THEN 'Faute de frappe : chiffres du code, code connu de la table'
                WHEN r.nb_codes = 1 THEN 'Code unique de la même rue'
                ELSE 'Code unique de la ville' END AS Regle
    FROM {{table}} t
    LEFT JOIN Codes_Valides k ON {CHIFFRES_CP} = k.code
    LEFT JOIN Codes_Rue r ON UPPER(TRIM(t.Nom_Rue)) = r.rue
    CROSS JOIN Code_Ville v"""

# Codes INSEE ajoutés au référentiel CSP : (code, intitulé, libellés de Paris sans accents).
EXTENSION_INSEE = [
    ("7", "Retraités", ("retraite", "retraitee", "retraites", "retraitees")),
    ("8", "Autres personnes sans activité professionnelle", ("etudiant", "etudiante", "etudiants")),
]
SANS_ACCENT = "TRANSLATE(LOWER(TRIM({c})), 'àâäáçéèêëîïíôöóùûüúÿ', 'aaaaceeeeiiiooouuuuy')"

# Libellé de Paris -> code (correspondance, puis extension INSEE) ; un code reste un code.
CSP_PARIS = f"""
    SELECT t.*, COALESCE(c.ID_CSP, e.ID_CSP, t.CSP) AS Nouvelle_Valeur
    FROM Population_Paris t
    LEFT JOIN Correspondance_CSP c ON LOWER(TRIM(t.CSP)) = LOWER(TRIM(c.Libelle))
    LEFT JOIN Extension_INSEE e ON {SANS_ACCENT.format(c='t.CSP')} = e.libelle"""

TAUX_CP = f"""
    SELECT ROUND(100 * AVG(CASE WHEN TRIM(Code_Postal) RLIKE {FORMAT_CP} THEN 1 ELSE 0 END), 2) AS taux
    FROM {{table}}"""
TAUX_CSP = """
    SELECT ROUND(100 * AVG(CASE WHEN r.code IS NOT NULL THEN 1 ELSE 0 END), 2) AS taux
    FROM Population_Paris p
    LEFT JOIN (SELECT DISTINCT TRIM(ID_CSP) AS code FROM CSP) r ON TRIM(p.CSP) = r.code"""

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


def vue_en_lignes(spark, vue):
    df = spark.table(vue)
    return [df.columns, dans_ordre(vue, df.columns, [["" if v is None else v for v in l] for l in df.collect()])]


def mesurer(chemin):
    """Taux de conformité des codes postaux et des CSP de Paris, pour une version des tables."""
    spark = session("DQ_Conformite_Mesure")
    try:
        taux = {}
        for table in CONSOMMATIONS:
            lire(spark, table, chemin(table))
            taux[table] = float(spark.sql(TAUX_CP.format(table=table)).first()["taux"])
        lire(spark, "CSP", chemin("CSP"))
        lire(spark, "Population_Paris", chemin("Population_Paris"))
        taux["Population_Paris"] = float(spark.sql(TAUX_CSP).first()["taux"])
        return taux
    finally:
        spark.stop()


# --- Tâches -------------------------------------------------------------------

def verifier_sources():
    """Les sources existent et contiennent les colonnes utilisées."""
    for table, colonnes in COLONNES_UTILES.items():
        if not os.path.isfile(chemin_source(table)):
            raise FileNotFoundError(chemin_source(table))
        manquantes = colonnes - set(entete(chemin_source(table)))
        if manquantes:
            raise ValueError(f"Colonnes absentes de {table} : {manquantes}")


def mesurer_avant():
    return mesurer(chemin_source)


def corriger():
    """Codes postaux, référentiel CSP étendu et CSP de Paris traduites."""
    copies, journal, signalements, ajouts = {}, [], [], {}
    spark = session("DQ_Conformite_Correction")
    try:
        # 1. Codes postaux.
        for table in CONSOMMATIONS:
            lire(spark, table, chemin_courant(table))
            colonnes = spark.table(table).columns
            spark.sql(CODES_POSTAUX.format(table=table)).createOrReplaceTempView("Corrections")
            journal += [[table, l["ID_Adr"], "Code_Postal", l["Code_Postal"], l["Nouvelle_Valeur"], l["Regle"]]
                        for l in spark.sql("SELECT * FROM Corrections "
                                           "WHERE NOT (Code_Postal <=> Nouvelle_Valeur)").collect()]
            signalements += [[table, l["ID_Adr"], "Code_Postal", l["Nouvelle_Valeur"],
                              "Aucun code de référence : à valider"]
                             for l in spark.sql(f"SELECT * FROM Corrections "
                                                f"WHERE NOT TRIM(Nouvelle_Valeur) RLIKE {FORMAT_CP}").collect()]
            # Même schéma que la source : Code_Postal remplacé, aucune colonne ajoutée.
            spark.table("Corrections").selectExpr(*[
                "Nouvelle_Valeur AS Code_Postal" if c == "Code_Postal" else f"`{c}`" for c in colonnes
            ]).createOrReplaceTempView(table)
            copies[table] = vue_en_lignes(spark, table)

        # 2. Référentiel CSP : codes INSEE 7 et 8 ajoutés s'ils manquent.
        lire(spark, "CSP", chemin_courant("CSP"))
        colonnes = spark.table("CSP").columns
        presents = {l["code"] for l in spark.sql("SELECT TRIM(ID_CSP) AS code FROM CSP").collect()}
        ajouts["CSP"] = 0
        for code, intitule, _ in EXTENSION_INSEE:
            if code in presents:
                continue
            valeurs = {"ID_CSP": code, "Desc": intitule}
            ligne = ", ".join(f"'{valeurs[c]}' AS `{c}`" if c in valeurs else f"CAST(NULL AS STRING) AS `{c}`"
                              for c in colonnes)
            spark.sql(f"SELECT * FROM CSP UNION ALL SELECT {ligne}").createOrReplaceTempView("CSP")
            journal.append(["CSP", code, "ID_CSP", "", code, f"Code INSEE ajouté : {intitule}"])
            ajouts["CSP"] += 1
        # Remplacer aussi les anciens libellés de salaire par de vrais NULL.
        colonnes_salaires = ("Salair_Moyen", "Salaire_Min", "Salaire_Max")
        for c in colonnes_salaires:
            for l in spark.sql(f"""
                SELECT ID_CSP, `{c}` AS Valeur_Origine FROM CSP
                WHERE TRIM(ID_CSP) IN ('7', '8')
                  AND LOWER(TRIM(`{c}`)) = 'non applicable'
            """).collect():
                journal.append(["CSP", l["ID_CSP"], c, l["Valeur_Origine"], None,
                                "Salaire remplacé par NULL"])

        spark.table("CSP").selectExpr(*[
            f"CASE WHEN TRIM(ID_CSP) IN ('7', '8') "
            f"AND LOWER(TRIM(`{c}`)) = 'non applicable' "
            f"THEN CAST(NULL AS STRING) ELSE `{c}` END AS `{c}`"
            if c in colonnes_salaires else f"`{c}`"
            for c in colonnes
        ]).createOrReplaceTempView("CSP")
        copies["CSP"] = vue_en_lignes(spark, "CSP")

        # 3. CSP de Paris traduites en codes.
        spark.createDataFrame([(libelle, code) for code, _, libelles in EXTENSION_INSEE for libelle in libelles],
                              "libelle string, ID_CSP string").createOrReplaceTempView("Extension_INSEE")
        lire(spark, "Correspondance_CSP", chemin_source("Correspondance_CSP"))
        lire(spark, "Population_Paris", chemin_courant("Population_Paris"))
        colonnes = spark.table("Population_Paris").columns
        spark.sql(CSP_PARIS).createOrReplaceTempView("Corrections")
        journal += [["Population_Paris", l["ID_Personne"], "CSP", l["CSP"], l["Nouvelle_Valeur"],
                     "Libellé traduit (Correspondance_CSP, puis codes INSEE 7 et 8)"]
                    for l in spark.sql("SELECT * FROM Corrections WHERE NOT (CSP <=> Nouvelle_Valeur)").collect()]
        spark.table("Corrections").selectExpr(*[
            "Nouvelle_Valeur AS CSP" if c == "CSP" else f"`{c}`" for c in colonnes
        ]).createOrReplaceTempView("Population_Paris")
        signalements += [["Population_Paris", l["ID_Personne"], "CSP", l["CSP"],
                          "Libellé absent du référentiel CSP : à valider"]
                         for l in spark.sql("SELECT p.ID_Personne, p.CSP FROM Population_Paris p "
                                            "LEFT ANTI JOIN CSP r ON TRIM(p.CSP) = TRIM(r.ID_CSP)").collect()]
        copies["Population_Paris"] = vue_en_lignes(spark, "Population_Paris")
    finally:
        spark.stop()
    return {"copies": copies, "journal": journal, "signalements": signalements, "ajouts": ajouts}


def controler_schema(**context):
    """Chaque copie garde exactement les colonnes de sa source, et ses lignes (+ codes ajoutés)."""
    resultat = context["ti"].xcom_pull(task_ids="corriger")
    for table, (colonnes, lignes) in resultat["copies"].items():
        source = entete(chemin_source(table))
        if colonnes != source:
            raise ValueError(f"Schéma modifié pour {table} : {colonnes} au lieu de {source}")
        with open(chemin_courant(table), encoding="utf-8-sig") as fichier:
            attendu = sum(1 for l in fichier if l.strip()) - 1 + resultat["ajouts"].get(table, 0)
        if len(lignes) != attendu:
            raise ValueError(f"{table} : {len(lignes)} lignes au lieu de {attendu}")
    print(f"Schéma conforme : {list(resultat['copies'])}")


def ecrire_copies(**context):
    for table, (colonnes, lignes) in context["ti"].xcom_pull(task_ids="corriger")["copies"].items():
        ecrire_csv(os.path.join(AMELIORE_DIR, f"{table}.csv"), colonnes, lignes)
        print(f"Copie écrite : {table} ({len(lignes)} lignes)")


def journaliser(**context):
    """Journal commun (ajout sans doublon) et liste des valeurs à valider."""
    resultat = context["ti"].xcom_pull(task_ids="corriger")
    existantes = []
    if os.path.isfile(JOURNAL):
        with open(JOURNAL, encoding="utf-8", newline="") as fichier:
            existantes = [l for l in list(csv.reader(fichier, delimiter=";"))[1:] if l]
    deja = {tuple(l) for l in existantes}
    nouvelles = [[DIMENSION] + ["" if v is None else str(v) for v in e] for e in resultat["journal"]]
    ecrire_csv(JOURNAL, JOURNAL_COLONNES, existantes + [l for l in nouvelles if tuple(l) not in deja])
    ecrire_csv(SIGNALEMENTS, ["Table", "Identifiant", "Colonne", "Valeur", "Motif"], resultat["signalements"])
    print(f"{len(nouvelles)} correction(s), {len(resultat['signalements'])} valeur(s) à valider")


def mesurer_apres():
    return mesurer(chemin_courant)


def ecrire_bilan(**context):
    """Bilan avant/après, même format (séparateur virgule) que les CSV d'audit."""
    avant = context["ti"].xcom_pull(task_ids="mesurer_avant")
    apres = context["ti"].xcom_pull(task_ids="mesurer_apres")
    mesures = {"Consommation_Paris": "Conformité de Code_Postal (%)",
               "Consommation_Evry": "Conformité de Code_Postal (%)",
               "Population_Paris": "Conformité de CSP (%)"}
    ecrire_csv(BILAN, ["Dimension", "Mesure", "Table", "Avant", "Apres", "Objectif", "Atteint"],
               [[DIMENSION, mesure, table, avant[table], apres[table], "100",
                 "Oui" if apres[table] >= 100 else "Non"] for table, mesure in mesures.items()],
               separateur=",")
    print(f"Bilan écrit : {BILAN}")


with DAG(
    dag_id="amelioration_conformite",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["datascale", "amelioration", "conformite"],
    description="Codes postaux corrigés (fautes de frappe, rue, ville), CSP traduites, référentiel étendu",
) as dag:
    etapes = [PythonOperator(task_id=f.__name__, python_callable=f) for f in (
        verifier_sources, mesurer_avant, corriger, controler_schema,
        ecrire_copies, journaliser, mesurer_apres, ecrire_bilan)]
    for amont, aval in zip(etapes, etapes[1:]):
        amont >> aval
