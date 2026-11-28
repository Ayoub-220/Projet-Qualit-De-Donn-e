"""DAG d'amélioration : hétérogénéité des échelles et granularité IRIS.

1. Échelle : si les deux villes ne sont pas à la même échelle (rapport des médianes
   > 1 000, facteur entre Wh et kWh), les consommations de la ville dont la médiane est
   la plus haute (Paris) sont divisées par 1 000. Relancer le DAG ne divise pas deux fois.
2. Écriture des IRIS : un même IRIS écrit de deux façons (AGUADO / Aguado) n'en garde
   qu'une, dans la copie de IRIS.
3. Granularité : la rue Broca traverse deux IRIS. Le référentiel IRIS_Code_Postal.csv
   (arrondissement de chaque quartier de Paris) est vérifié contre les compteurs, puis
   publié pour le ré-audit : le code postal du compteur (75005) désigne Val de Grace 1.
   L'ETL applique la même règle dans ses prétraitements.

Les copies de data/ameliore/ gardent exactement le schéma des sources ; chaque correction
est tracée dans data/ameliore/journal_corrections.csv. Les sources ne sont jamais modifiées.

Étapes : verifier_sources -> mesurer_avant -> corriger -> controler_schema
         -> ecrire_copies -> journaliser -> mesurer_apres -> ecrire_bilan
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
VILLES = {"Paris": "Consommation_Paris", "Evry": "Consommation_Evry"}
REFERENTIEL = "IRIS_Code_Postal"  # Code postal de chaque IRIS de Paris.
COLONNES_UTILES = {
    "Consommation_Paris": {"ID_Adr", "Nom_Rue", "Code_Postal", "NB_KW_Jour"},
    "Consommation_Evry": {"ID_Adr", "Nom_Rue", "Code_Postal", "NB_KW_Jour"},
    "IRIS": {"ID_Rue", "ID_Ville", "ID_IRIS"},
    REFERENTIEL: {"ID_IRIS", "Code_Postal"},
}
SEUIL_RATIO = 1000.0  # Facteur entre Wh et kWh.

# Texte "19403,56" -> nombre 19403.56.
NOMBRE = "CAST(REPLACE(TRIM({c}), ',', '.') AS DOUBLE)"
CHIFFRES_CP = "SUBSTRING(REGEXP_REPLACE({c}, '[^0-9]', ''), 1, 5)"  # "750050" -> "75005"

MEDIANE = """
    SELECT percentile_approx({nombre}, 0.5, 1000000) AS mediane
    FROM {table} WHERE {nombre} IS NOT NULL"""

# DECIMAL évite l'écriture scientifique ; on garde la virgule décimale des sources.
CONVERSION = f"""
    SELECT t.*,
           CASE WHEN {NOMBRE.format(c='t.NB_KW_Jour')} IS NULL THEN t.NB_KW_Jour
                ELSE REPLACE(CAST(CAST({NOMBRE.format(c='t.NB_KW_Jour')} / 1000 AS DECIMAL(20, 9))
                                  AS STRING), '.', ',') END AS Nouvelle_Valeur
    FROM {{table}} t"""

# Une seule écriture par IRIS : la même règle que l'ETL (AGUADO -> Aguado).
IRIS_HARMONISE = """
    SELECT t.*, MAX(TRIM(t.ID_IRIS)) OVER (PARTITION BY LOWER(TRIM(t.ID_IRIS))) AS Nouvelle_Valeur
    FROM IRIS t"""

# Part des compteurs de Paris rattachés à un seul IRIS. Sans code postal (avant) : une rue à
# plusieurs IRIS est ambiguë. Avec code postal (après) : elle ne l'est plus si le code postal
# du compteur désigne exactement un de ses IRIS.
COMPTEURS_NON_AMBIGUS = f"""
    WITH Iris_Rue AS (
        SELECT DISTINCT LOWER(TRIM(ID_Rue)) AS rue, LOWER(TRIM(ID_IRIS)) AS iris
        FROM IRIS WHERE ID_Ville = 'Paris'
    ),
    Nb AS (SELECT rue, COUNT(*) AS nb FROM Iris_Rue GROUP BY rue),
    Compteurs AS (
        SELECT ID_Adr, LOWER(TRIM(Nom_Rue)) AS rue, {CHIFFRES_CP.format(c='Code_Postal')} AS cp
        FROM Consommation_Paris
    ),
    Choix AS (
        SELECT c.ID_Adr, COUNT(*) AS n
        FROM Compteurs c
        JOIN Iris_Rue i ON c.rue = i.rue
        JOIN {REFERENTIEL} r ON i.iris = LOWER(TRIM(r.ID_IRIS)) AND TRIM(r.Code_Postal) = c.cp
        GROUP BY c.ID_Adr
    )
    SELECT ROUND(100 * AVG(CASE WHEN COALESCE(nb.nb, 0) <= 1 THEN 1
                                WHEN {{avec_cp}} AND ch.n = 1 THEN 1 ELSE 0 END), 2) AS taux
    FROM Compteurs c
    LEFT JOIN Nb nb ON c.rue = nb.rue
    LEFT JOIN Choix ch ON c.ID_Adr = ch.ID_Adr"""

# Compteurs d'une rue à plusieurs IRIS et IRIS retenu par le code postal (pour le journal).
RATTACHEMENTS = f"""
    WITH Iris_Rue AS (
        SELECT DISTINCT LOWER(TRIM(ID_Rue)) AS rue, TRIM(ID_IRIS) AS iris
        FROM IRIS WHERE ID_Ville = 'Paris'
    ),
    Multiples AS (SELECT rue, CONCAT_WS(' ; ', SORT_ARRAY(COLLECT_LIST(iris))) AS tous
                  FROM Iris_Rue GROUP BY rue HAVING COUNT(*) > 1)
    SELECT c.ID_Adr, m.tous, MIN(i.iris) AS retenu
    FROM Consommation_Paris c
    JOIN Multiples m ON LOWER(TRIM(c.Nom_Rue)) = m.rue
    JOIN Iris_Rue i ON i.rue = m.rue
    JOIN {REFERENTIEL} r ON LOWER(i.iris) = LOWER(TRIM(r.ID_IRIS))
                        AND TRIM(r.Code_Postal) = {CHIFFRES_CP.format(c='c.Code_Postal')}
    GROUP BY c.ID_Adr, m.tous"""

# Vérification du référentiel : pour chaque IRIS de Paris, les compteurs de ses rues à un
# seul IRIS doivent avoir le code postal annoncé par le référentiel.
CONTRADICTIONS = f"""
    WITH Iris_Rue AS (
        SELECT DISTINCT LOWER(TRIM(ID_Rue)) AS rue, TRIM(ID_IRIS) AS iris
        FROM IRIS WHERE ID_Ville = 'Paris'
    ),
    Simples AS (SELECT rue, MIN(iris) AS iris FROM Iris_Rue GROUP BY rue HAVING COUNT(*) = 1)
    SELECT DISTINCT s.iris, r.Code_Postal AS attendu, {CHIFFRES_CP.format(c='c.Code_Postal')} AS observe
    FROM Consommation_Paris c
    JOIN Simples s ON LOWER(TRIM(c.Nom_Rue)) = s.rue
    JOIN {REFERENTIEL} r ON LOWER(s.iris) = LOWER(TRIM(r.ID_IRIS))
    WHERE TRIM(r.Code_Postal) <> {CHIFFRES_CP.format(c='c.Code_Postal')}"""

ECRITURES_IRIS = ("SELECT COUNT(*) - COUNT(DISTINCT LOWER(ID_IRIS)) AS n "
                  "FROM (SELECT DISTINCT TRIM(ID_IRIS) AS ID_IRIS FROM IRIS)")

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
    # Copie laissée par une version précédente (ex. colonne NB_KW_Jour_Origine) :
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
    """Remet les lignes dans l'ordre du fichier lu (Spark ne garantit pas l'ordre).

    La clé est faite des deux premières colonnes : IRIS a plusieurs lignes par rue.
    """
    with open(chemin_courant(table), encoding="utf-8-sig", newline="") as fichier:
        lues = [l for l in list(csv.reader(fichier, delimiter=";"))[1:] if l]
    ordre = {}
    for i, l in enumerate(lues):
        ordre.setdefault(tuple(c.lower() for c in l[:2]), i)
    return sorted(lignes, key=lambda l: ordre.get(tuple(str(c).lower() for c in l[:2]), len(ordre)))


def vue_en_lignes(spark, vue):
    df = spark.table(vue)
    return [df.columns, dans_ordre(vue, df.columns, [["" if v is None else v for v in l] for l in df.collect()])]


def remplacer(spark, table, colonne, requete):
    """Remplace <colonne> par Nouvelle_Valeur ; même schéma que la source."""
    colonnes = spark.table(table).columns
    spark.sql(requete).selectExpr(*[
        f"Nouvelle_Valeur AS `{c}`" if c == colonne else f"`{c}`" for c in colonnes
    ]).createOrReplaceTempView(table)


def session(nom):
    return SparkSession.builder.appName(nom).master("local[2]").getOrCreate()


def mediane(spark, table):
    return spark.sql(MEDIANE.format(nombre=NOMBRE.format(c="NB_KW_Jour"), table=table)).first()["mediane"]


def mesurer(chemin, avec_cp):
    """Échelle, écritures des IRIS et granularité, pour une version des tables."""
    spark = session("DQ_Heterogeneite_Mesure")
    try:
        for table in list(VILLES.values()) + ["IRIS"]:
            lire(spark, table, chemin(table))
        lire(spark, REFERENTIEL, chemin(REFERENTIEL))
        return {
            "rapport": mediane(spark, "Consommation_Paris") / mediane(spark, "Consommation_Evry"),
            "ecritures_iris": int(spark.sql(ECRITURES_IRIS).first()["n"]),
            "non_ambigus": float(spark.sql(COMPTEURS_NON_AMBIGUS.format(
                avec_cp="TRUE" if avec_cp else "FALSE")).first()["taux"]),
        }
    finally:
        spark.stop()


# --- Tâches -------------------------------------------------------------------

def verifier_sources():
    """Les sources et le référentiel existent et contiennent les colonnes utilisées."""
    for table, colonnes in COLONNES_UTILES.items():
        if not os.path.isfile(chemin_source(table)):
            raise FileNotFoundError(chemin_source(table))
        manquantes = colonnes - set(entete(chemin_source(table)))
        if manquantes:
            raise ValueError(f"Colonnes absentes de {table} : {manquantes}")


def mesurer_avant():
    """Sources d'origine ; la granularité ne dispose que du nom de rue."""
    return mesurer(chemin_source, avec_cp=False)


def corriger():
    """Échelle des consommations, écriture des IRIS et vérification du référentiel."""
    copies, journal = {}, []
    spark = session("DQ_Heterogeneite_Correction")
    try:
        for table in list(VILLES.values()) + ["IRIS"]:
            lire(spark, table, chemin_courant(table))
        lire(spark, REFERENTIEL, chemin_source(REFERENTIEL))

        # 1. Échelle : la ville dont la médiane est la plus haute est divisée par 1 000.
        medianes = {table: mediane(spark, table) for table in VILLES.values()}
        haute, basse = sorted(medianes, key=medianes.get, reverse=True)
        if medianes[haute] / medianes[basse] > SEUIL_RATIO:
            spark.table(haute).createOrReplaceTempView("Avant_Conversion")
            remplacer(spark, haute, "NB_KW_Jour", CONVERSION.format(table=haute))
            journal += [[haute, l["ID_Adr"], "NB_KW_Jour", l["avant"], l["apres"],
                         "Wh -> kWh : division par 1 000"]
                        for l in spark.sql(f"""
                            SELECT a.ID_Adr, a.NB_KW_Jour AS avant, n.NB_KW_Jour AS apres
                            FROM Avant_Conversion a JOIN {haute} n ON a.ID_Adr = n.ID_Adr
                            WHERE NOT (a.NB_KW_Jour <=> n.NB_KW_Jour)""").collect()]
            copies[haute] = vue_en_lignes(spark, haute)
        else:
            print("Déjà à la même échelle : aucune conversion")

        # 2. Une seule écriture par IRIS.
        spark.table("IRIS").createOrReplaceTempView("Avant_Harmonisation")
        remplacer(spark, "IRIS", "ID_IRIS", IRIS_HARMONISE)
        changements = spark.sql("""
            SELECT DISTINCT a.ID_Rue, a.ID_IRIS AS avant, n.ID_IRIS AS apres
            FROM Avant_Harmonisation a
            JOIN IRIS n ON a.ID_Rue = n.ID_Rue AND a.ID_Ville = n.ID_Ville
                       AND LOWER(TRIM(a.ID_IRIS)) = LOWER(TRIM(n.ID_IRIS))
            WHERE TRIM(a.ID_IRIS) <> TRIM(n.ID_IRIS)""").collect()
        journal += [["IRIS", l["ID_Rue"], "ID_IRIS", l["avant"], l["apres"],
                     "Même IRIS, une seule écriture"] for l in changements]
        if changements:
            copies["IRIS"] = vue_en_lignes(spark, "IRIS")

        # 3. Référentiel IRIS -> code postal : vérifié contre les compteurs, puis publié.
        contradictions = spark.sql(CONTRADICTIONS).collect()
        if contradictions:
            raise ValueError(f"Le référentiel {REFERENTIEL} contredit les compteurs : "
                             f"{[tuple(l) for l in contradictions]}")
        journal += [["Consommation_Paris", l["ID_Adr"], "IRIS (rattachement)", l["tous"], l["retenu"],
                     "Rue à plusieurs IRIS : IRIS du code postal du compteur"]
                    for l in spark.sql(RATTACHEMENTS).collect()]
        copies[REFERENTIEL] = vue_en_lignes(spark, REFERENTIEL)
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
    """Copies corrigées ; la granularité utilise le référentiel publié."""
    return mesurer(chemin_courant, avec_cp=True)


def ecrire_bilan(**context):
    """Bilan avant/après, même format (séparateur virgule) que les CSV d'audit."""
    avant = context["ti"].xcom_pull(task_ids="mesurer_avant")
    apres = context["ti"].xcom_pull(task_ids="mesurer_apres")
    meme = lambda r: "Oui" if max(r, 1 / r) <= SEUIL_RATIO else "Non"
    villes = "Consommation_Paris;Consommation_Evry"
    ecrire_csv(BILAN, ["Dimension", "Mesure", "Table", "Avant", "Apres", "Objectif", "Atteint"], [
        [DIMENSION, "Rapport des médianes Paris / Évry", villes,
         round(avant["rapport"], 2), round(apres["rapport"], 2), f"<= {SEUIL_RATIO:g}", meme(apres["rapport"])],
        [DIMENSION, "Même échelle Paris / Évry", villes,
         meme(avant["rapport"]), meme(apres["rapport"]), "Oui", meme(apres["rapport"])],
        [DIMENSION, "IRIS écrits de plusieurs façons", "IRIS",
         avant["ecritures_iris"], apres["ecritures_iris"], "0", "Oui" if apres["ecritures_iris"] == 0 else "Non"],
        [DIMENSION, "Compteurs à IRIS non ambigu (%)", "Consommation_Paris",
         avant["non_ambigus"], apres["non_ambigus"], "100", "Oui" if apres["non_ambigus"] >= 100 else "Non"],
    ], separateur=",")
    print(f"Rapport des médianes : {avant['rapport']:.2f} -> {apres['rapport']:.2f} ; "
          f"compteurs non ambigus : {avant['non_ambigus']} -> {apres['non_ambigus']} %")


with DAG(
    dag_id="amelioration_heterogeneite",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["datascale", "amelioration", "heterogeneite"],
    description="Paris en kWh, une écriture par IRIS, rue Broca rattachée par code postal",
) as dag:
    etapes = [PythonOperator(task_id=f.__name__, python_callable=f) for f in (
        verifier_sources, mesurer_avant, corriger, controler_schema,
        ecrire_copies, journaliser, mesurer_apres, ecrire_bilan)]
    for amont, aval in zip(etapes, etapes[1:]):
        amont >> aval
