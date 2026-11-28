"""DAG d'amélioration : cohérence.

Règle corrigée : l'adresse d'une personne doit correspondre à un compteur de sa ville.
Quand aucune correspondance n'existe, mais qu'elle existe une fois le suffixe du numéro
retiré (« 2bis rue Voltaire » -> compteur du « 2 rue Voltaire »), l'adresse est ramenée
au numéro du compteur : bis, ter et quater désignent le même immeuble.

La correction va dans data/ameliore/Population_<Ville>.csv, qui garde exactement le schéma
de la source ; seules les adresses sans compteur sont touchées, donc relancer le DAG ne
change rien de plus. Les rues absentes de IRIS sont signalées dans
data/ameliore/signalements_coherence.csv : aucune donnée ne permet de deviner leur IRIS.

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
SIGNALEMENTS = os.path.join(AMELIORE_DIR, "signalements_coherence.csv")
BILAN = os.path.join(DATA_DIR, "output", "audit_results", "amelioration", "bilan_coherence.csv")

DIMENSION = "Cohérence"
SUFFIXE = r"(?i)([0-9]+)\\s*(bis|ter|quater)\\b"  # « 2bis » -> « 2 »
# Ville -> (préfixe de l'adresse reconstruite, type de voie ajouté, jointure rue -> IRIS),
# mêmes règles que l'ETL et l'audit de cohérence.
VILLES = {
    "Paris": ("paris,", "rue",
              "LOWER(TRIM(c.Nom_Rue)) = LOWER(TRIM(i.ID_Rue)) AND i.ID_Ville = 'Paris'"),
    "Evry": ("evry-courcouronnes,91000,", "",
             "LOWER(TRIM(c.Nom_Rue)) LIKE ('% ' || LOWER(TRIM(i.ID_Rue))) AND i.ID_Ville = 'Evry-Courcouronnes'"),
}
COLONNES_UTILES = {"Population": {"ID_Personne", "Adresse"}, "Consommation": {"N", "Nom_Rue"},
                   "IRIS": {"ID_Rue", "ID_Ville", "ID_IRIS"}}
JOURNAL_COLONNES = ["Dimension", "Table", "Identifiant", "Colonne",
                    "Valeur_Origine", "Nouvelle_Valeur", "Regle"]


def cle(colonne):
    """Clé de comparaison : minuscules, sans accents ni espaces."""
    return (f"REPLACE(TRANSLATE(LOWER(TRIM({colonne})), "
            "'àâäáçéèêëîïíôöóùûüúÿ', 'aaaaceeeeiiiooouuuuy'), ' ', '')")


# Adresse inchangée si elle correspond à un compteur ; sinon, sans suffixe si cela suffit.
CORRECTION = """
    WITH Compteurs AS (
        SELECT DISTINCT '{prefixe}' || TRIM(N) || '{voie}' || {cle_rue} AS adresse
        FROM Consommation_{ville}
    )
    SELECT t.*,
           CASE WHEN TRIM(COALESCE(t.Adresse, '')) = '' OR exacte.adresse IS NOT NULL
                     OR sans_suffixe.adresse IS NULL THEN t.Adresse
                ELSE TRIM(REGEXP_REPLACE(t.Adresse, '{suffixe}', '$1')) END AS Nouvelle_Valeur
    FROM Population_{ville} t
    LEFT JOIN Compteurs exacte ON {cle_adresse} = exacte.adresse
    LEFT JOIN Compteurs sans_suffixe ON {cle_sans_suffixe} = sans_suffixe.adresse"""

# Taux de la règle « adresse liée à un compteur » (même calcul que l'audit).
TAUX_ADRESSES = """
    SELECT ROUND(100 * AVG(CASE WHEN c.adresse IS NULL THEN 0 ELSE 1 END), 2) AS taux
    FROM {personnes} p
    LEFT JOIN (SELECT DISTINCT '{prefixe}' || TRIM(N) || '{voie}' || {cle_rue} AS adresse
               FROM Consommation_{ville}) c
      ON {cle_adresse} = c.adresse
    WHERE TRIM(p.Adresse) <> ''"""

RUES_SANS_IRIS = """
    SELECT DISTINCT c.Nom_Rue FROM Consommation_{ville} c
    LEFT ANTI JOIN IRIS i ON {jointure}
    WHERE TRIM(c.Nom_Rue) <> ''"""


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


def taux_adresses(spark, personnes, ville):
    prefixe, voie, _ = VILLES[ville]
    return float(spark.sql(TAUX_ADRESSES.format(
        personnes=personnes, prefixe=prefixe, voie=voie, ville=ville,
        cle_rue=cle("Nom_Rue"), cle_adresse=cle("p.Adresse"))).first()["taux"] or 0)


def mesurer(chemin):
    """Taux d'adresses liées à un compteur, par ville, pour une version des tables."""
    spark = session("DQ_Coherence_Mesure")
    try:
        resultats = {}
        for ville in VILLES:
            lire(spark, f"Consommation_{ville}", chemin(f"Consommation_{ville}"))
            lire(spark, f"Population_{ville}", chemin(f"Population_{ville}"))
            resultats[f"Population_{ville}"] = taux_adresses(spark, f"Population_{ville}", ville)
        return resultats
    finally:
        spark.stop()


# --- Tâches -------------------------------------------------------------------

def verifier_sources():
    """Les sources existent et contiennent les colonnes utilisées."""
    tables = ["IRIS"] + [f"{t}_{v}" for t in ("Population", "Consommation") for v in VILLES]
    for table in tables:
        if not os.path.isfile(chemin_source(table)):
            raise FileNotFoundError(chemin_source(table))
        manquantes = COLONNES_UTILES[table.split("_")[0]] - set(entete(chemin_source(table)))
        if manquantes:
            raise ValueError(f"Colonnes absentes de {table} : {manquantes}")


def mesurer_avant():
    return mesurer(chemin_source)


def corriger():
    """Adresses ramenées au numéro du compteur ; rues sans IRIS listées."""
    copies, journal, signalements = {}, [], []
    spark = session("DQ_Coherence_Correction")
    try:
        lire(spark, "IRIS", chemin_courant("IRIS"))
        for ville, (prefixe, voie, jointure) in VILLES.items():
            table = f"Population_{ville}"
            lire(spark, f"Consommation_{ville}", chemin_courant(f"Consommation_{ville}"))
            lire(spark, table, chemin_courant(table))
            colonnes = spark.table(table).columns
            spark.table(table).createOrReplaceTempView("Avant_Correction")
            # Même schéma que la source : Adresse remplacée, aucune colonne ajoutée.
            spark.sql(CORRECTION.format(
                prefixe=prefixe, voie=voie, ville=ville, suffixe=SUFFIXE, cle_rue=cle("Nom_Rue"),
                cle_adresse=cle("t.Adresse"),
                cle_sans_suffixe=cle(f"REGEXP_REPLACE(t.Adresse, '{SUFFIXE}', '$1')"),
            )).selectExpr(*[
                "Nouvelle_Valeur AS `Adresse`" if c == "Adresse" else f"`{c}`" for c in colonnes
            ]).createOrReplaceTempView(table)
            journal += [[table, l["id"], "Adresse", l["avant"], l["apres"],
                         "Suffixe bis/ter retiré : adresse du compteur de l'immeuble"]
                        for l in spark.sql(f"""
                            SELECT a.ID_Personne AS id, a.Adresse AS avant, n.Adresse AS apres
                            FROM Avant_Correction a JOIN {table} n ON a.ID_Personne = n.ID_Personne
                            WHERE NOT (a.Adresse <=> n.Adresse)""").collect()]
            signalements += [[f"Consommation_{ville}", "Nom_Rue", l["Nom_Rue"],
                              "Rue absente de IRIS : IRIS à fournir par un référentiel"]
                             for l in spark.sql(RUES_SANS_IRIS.format(ville=ville, jointure=jointure)).collect()]
            df = spark.table(table)
            copies[table] = [df.columns, dans_ordre(table, df.columns,
                                                    [["" if v is None else v for v in l] for l in df.collect()])]
    finally:
        spark.stop()
    return {"copies": copies, "journal": journal, "signalements": signalements}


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
    """Journal commun (ajout sans doublon) et liste des rues sans IRIS."""
    resultat = context["ti"].xcom_pull(task_ids="corriger")
    existantes = []
    if os.path.isfile(JOURNAL):
        with open(JOURNAL, encoding="utf-8", newline="") as fichier:
            existantes = [l for l in list(csv.reader(fichier, delimiter=";"))[1:] if l]
    deja = {tuple(l) for l in existantes}
    nouvelles = [[DIMENSION] + ["" if v is None else str(v) for v in e] for e in resultat["journal"]]
    ecrire_csv(JOURNAL, JOURNAL_COLONNES, existantes + [l for l in nouvelles if tuple(l) not in deja])
    ecrire_csv(SIGNALEMENTS, ["Table", "Colonne", "Valeur", "Motif"], resultat["signalements"])
    print(f"{len(nouvelles)} correction(s), {len(resultat['signalements'])} rue(s) sans IRIS")


def mesurer_apres():
    return mesurer(chemin_courant)


def ecrire_bilan(**context):
    """Bilan avant/après, même format (séparateur virgule) que les CSV d'audit."""
    avant = context["ti"].xcom_pull(task_ids="mesurer_avant")
    apres = context["ti"].xcom_pull(task_ids="mesurer_apres")
    ecrire_csv(BILAN, ["Dimension", "Mesure", "Table", "Avant", "Apres", "Objectif", "Atteint"],
               [[DIMENSION, "Adresses liées à un compteur (%)", table, avant[table], apres[table], "100",
                 "Oui" if apres[table] >= 100 else "Non"] for table in avant], separateur=",")
    print(f"Bilan écrit : {BILAN}")


with DAG(
    dag_id="amelioration_coherence",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["datascale", "amelioration", "coherence"],
    description="Adresses ramenées au compteur de l'immeuble (bis/ter), rues sans IRIS signalées",
) as dag:
    etapes = [PythonOperator(task_id=f.__name__, python_callable=f) for f in (
        verifier_sources, mesurer_avant, corriger, controler_schema,
        ecrire_copies, journaliser, mesurer_apres, ecrire_bilan)]
    for amont, aval in zip(etapes, etapes[1:]):
        amont >> aval
