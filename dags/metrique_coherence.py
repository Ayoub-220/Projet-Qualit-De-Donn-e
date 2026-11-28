"""DAG d'audit : cohérence des données.

Une donnée cohérente ne contredit ni une autre donnée de la même table, ni
celle d'une autre source. Quatre règles, mesurées sur les sources brutes :

  1. Salaires     : Salaire_Min <= Salair_Moyen <= Salaire_Max dans CSP.
  2. Adresses     : l'adresse d'une personne correspond à un compteur de sa ville.
  3. Rues         : la rue d'un compteur existe dans le référentiel IRIS de sa ville.
  4. Identités    : une personne présente à Paris et à Évry a la même CSP dans les deux.

Les clés d'adresse ignorent la casse, les accents et les espaces, comme les
jointures de l'ETL : on teste le contenu, pas l'écriture. Les valeurs
manquantes ne sont pas comptées ici, elles relèvent de la complétude.
"""
from datetime import datetime
import csv
import os

from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context
from pyspark.sql import SparkSession

DATA_DIR = "/opt/airflow/dags/data"


def donnees_ameliorees():
    """Vrai quand le DAG est lancé avec {"donnees": "ameliorees"} : ré-audit après amélioration."""
    return get_current_context()["params"].get("donnees") == "ameliorees"


def dossier_resultats():
    racine = "audit_results_ameliorees" if donnees_ameliorees() else "audit_results"
    return os.path.join(DATA_DIR, "output", racine, "coherence")

TABLES = {
    "CSP": ("ID_CSP", "Salair_Moyen", "Salaire_Min", "Salaire_Max"),
    "Population_Paris": ("Nom", "Prénom", "Adresse", "CSP"),
    "Population_Evry": ("Nom", "Prénom", "Adresse", "CSP"),
    "Consommation_Paris": ("N", "Nom_Rue"),
    "Consommation_Evry": ("N", "Nom_Rue"),
    "IRIS": ("ID_Rue", "ID_Ville"),
    "Correspondance_CSP": ("Libelle", "ID_CSP"),  # Même table que l'ETL.
}
COLONNES_CSV = ["Nom_Mesure", "Dimension", "Table_Testee",
                "Nb_Lignes_Total", "Nb_Erreurs", "Taux_Conformite_Pct"]


def cle(colonne):
    """Clé de comparaison : minuscules, sans accents ni espaces."""
    return (f"REPLACE(TRANSLATE(LOWER(TRIM({colonne})), "
            "'àâäáçéèêëîïíôöóùûüúÿ', 'aaaaceeeeiiiooouuuuy'), ' ', '')")


def montant(colonne):
    """« 16 800 » -> 16800.0 : on garde chiffres et virgule décimale."""
    return f"CAST(REPLACE(REGEXP_REPLACE({colonne}, '[^0-9,]', ''), ',', '.') AS DOUBLE)"


def adresse_compteur(ville, prefixe, type_voie):
    """Personnes avec une adresse ; erreur si aucun compteur n'a cette adresse.

    LEFT ANTI JOIN garde les personnes SANS correspondance : ce sont les erreurs.
    """
    personnes = f"Population_{ville} p"
    filtre = "WHERE TRIM(p.Adresse) <> ''"
    return f"""
        SELECT
            (SELECT COUNT(*) FROM {personnes} {filtre}) AS total,
            (SELECT COUNT(*) FROM {personnes}
             LEFT ANTI JOIN Consommation_{ville} c
               ON {cle('p.Adresse')} = '{prefixe}' || TRIM(c.N) || '{type_voie}' || {cle('c.Nom_Rue')}
             {filtre}) AS erreurs"""


def rue_iris(ville, condition):
    """Compteurs avec une rue ; erreur si la rue est absente de IRIS pour cette ville."""
    compteurs = f"Consommation_{ville} c"
    filtre = "WHERE TRIM(c.Nom_Rue) <> ''"
    return f"""
        SELECT
            (SELECT COUNT(*) FROM {compteurs} {filtre}) AS total,
            (SELECT COUNT(*) FROM {compteurs} LEFT ANTI JOIN IRIS i ON {condition} {filtre}) AS erreurs"""


# Nom de la mesure -> (table testée, requête renvoyant total et erreurs).
REGLES = {
    "Coherence_Salaire_Min_Moyen_Max": ("CSP", f"""
        SELECT COUNT(*) AS total,
               COALESCE(SUM(CASE WHEN mini <= moyen AND moyen <= maxi THEN 0 ELSE 1 END), 0) AS erreurs
        FROM (SELECT {montant('Salaire_Min')} AS mini, {montant('Salair_Moyen')} AS moyen,
                     {montant('Salaire_Max')} AS maxi FROM CSP)
        WHERE mini IS NOT NULL AND moyen IS NOT NULL AND maxi IS NOT NULL"""),
    "Coherence_Adresse_Personne_Compteur": [
        ("Population_Paris", adresse_compteur("Paris", "paris,", "rue")),
        ("Population_Evry", adresse_compteur("Evry", "evry-courcouronnes,91000,", "")),
    ],
    "Coherence_Rue_Compteur_IRIS": [
        ("Consommation_Paris", rue_iris(
            "Paris", "LOWER(TRIM(c.Nom_Rue)) = LOWER(TRIM(i.ID_Rue)) AND i.ID_Ville = 'Paris'")),
        ("Consommation_Evry", rue_iris(
            "Evry", "LOWER(TRIM(c.Nom_Rue)) LIKE ('% ' || LOWER(TRIM(i.ID_Rue))) "
                    "AND i.ID_Ville = 'Evry-Courcouronnes'")),
    ],
    # Les libellés de Paris sont traduits par Correspondance_CSP avant comparaison.
    "Coherence_CSP_Identite_Paris_Evry": ("Population_Paris;Population_Evry", """
        SELECT COUNT(*) AS total,
               COALESCE(SUM(CASE WHEN COALESCE(t.ID_CSP, TRIM(p.CSP)) = TRIM(e.CSP)
                                 THEN 0 ELSE 1 END), 0) AS erreurs
        FROM Population_Paris p
        JOIN Population_Evry e
          ON LOWER(TRIM(p.Nom)) = LOWER(TRIM(e.Nom))
         AND LOWER(TRIM(p.`Prénom`)) = LOWER(TRIM(e.`Prénom`))
        LEFT JOIN Correspondance_CSP t ON LOWER(TRIM(p.CSP)) = LOWER(t.Libelle)"""),
}


def chemin(table):
    """Fichier audité : la copie améliorée si on ré-audite et qu'elle existe, sinon la source."""
    if donnees_ameliorees():
        copie = os.path.join(DATA_DIR, "ameliore", f"{table}.csv")
        if os.path.isfile(copie):
            return copie
    return os.path.join(DATA_DIR, f"{table}.csv")


def verifier_sources():
    """Étape 1 : fichiers présents et colonnes attendues, sans démarrer Spark."""
    for table, colonnes in TABLES.items():
        if not os.path.isfile(chemin(table)):
            raise FileNotFoundError(f"Source absente : {chemin(table)}")
        with open(chemin(table), encoding="utf-8-sig", newline="") as fichier:
            entete = [c.strip() for c in next(csv.reader(fichier, delimiter=";"), [])]
        manquantes = [c for c in colonnes if c not in entete]
        if manquantes:
            raise ValueError(f"Colonnes absentes dans {chemin(table)} : {manquantes}")
    print(f"{len(TABLES)} sources vérifiées")


def mesurer_regles():
    """Étape 2 : chaque source devient une vue SQL, puis chaque règle est une requête."""
    spark = (SparkSession.builder.appName("DQ_Coherence").master("local[2]")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    try:
        for table in TABLES:
            df = (spark.read.option("header", True).option("sep", ";")
                  .option("inferSchema", False).option("encoding", "UTF-8").csv(chemin(table)))
            for ancien in df.columns:
                nouveau = ancien.replace("﻿", "").strip()
                if nouveau != ancien:
                    df = df.withColumnRenamed(ancien, nouveau)
            df.createOrReplaceTempView(table)
        resultats = []
        for mesure, regles in REGLES.items():
            for table, requete in (regles if isinstance(regles, list) else [regles]):
                r = spark.sql(requete).first()
                resultats.append({"mesure": mesure, "table": table,
                                  "total": int(r["total"]), "erreurs": int(r["erreurs"])})
                print(f"{mesure} / {table} : {r['erreurs']} incohérence(s) sur {r['total']}")
        return resultats
    finally:
        spark.stop()


def exporter_csv(**context):
    """Étape 3 : calcul des taux et écriture du CSV unique lu par le tableau de bord."""
    resultats = context["ti"].xcom_pull(task_ids="mesurer_regles")
    if not resultats:
        raise ValueError("Mesures de cohérence absentes")
    lignes = []
    for r in resultats:
        if not 0 <= r["erreurs"] <= r["total"]:
            raise ValueError(f"Comptage invalide : {r}")
        taux = round(100 * (r["total"] - r["erreurs"]) / r["total"], 2) if r["total"] else None
        lignes.append([r["mesure"], "Cohérence", r["table"], r["total"], r["erreurs"], taux])
    dossier = dossier_resultats()
    sortie = os.path.join(dossier, "audit_coherence.csv")
    os.makedirs(dossier, exist_ok=True)
    temporaire = sortie + ".tmp"
    with open(temporaire, "w", encoding="utf-8", newline="") as fichier:
        ecriture = csv.writer(fichier)
        ecriture.writerow(COLONNES_CSV)
        ecriture.writerows(lignes)
    os.replace(temporaire, sortie)
    print(f"{len(lignes)} mesures exportées : {sortie}")


with DAG(
    dag_id="mesure_coherence",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    # "sources" : audit des données d'origine ; "ameliorees" : ré-audit des copies améliorées.
    params={"donnees": "sources"},
    tags=["datascale", "qualite", "coherence"],
    description="Cohérence des salaires, adresses, rues/IRIS et CSP entre Paris et Évry",
) as dag:
    verification = PythonOperator(task_id="verifier_sources", python_callable=verifier_sources)
    mesure = PythonOperator(task_id="mesurer_regles", python_callable=mesurer_regles)
    export = PythonOperator(task_id="exporter_csv", python_callable=exporter_csv)
    verification >> mesure >> export
