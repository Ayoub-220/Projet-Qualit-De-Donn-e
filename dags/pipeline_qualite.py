"""DAG d'enchaînement : ETL -> audit -> amélioration -> ré-audit.

Un seul lancement exécute tout le processus qualité, en cinq groupes de tâches :
  1. preparation    : vérifie les sources, vérifie que les DAG lancés existent et les sort
                      de pause, puis repart de zéro (copies corrigées effacées, décisions
                      humaines sur les doublons conservées).
  2. etl            : tables cibles (avec les prétraitements du mapping).
  3. audit_sources  : les 5 audits sur les sources d'origine -> output/audit_results/.
  4. amelioration   : les 5 DAG d'amélioration, l'un après l'autre, car chacun repart
                      des copies écrites par le précédent (data/ameliore/).
  5. re_audit       : les 5 mêmes audits, lancés avec {"donnees": "ameliorees"} ;
                      ils lisent les copies corrigées -> output/audit_results_ameliorees/.

Chaque étape attend la fin de la précédente et s'arrête si un DAG échoue.
Le tableau de bord compare ensuite les deux audits.
"""
from datetime import datetime
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup

DATA_DIR = "/opt/airflow/dags/data"
AMELIORE_DIR = os.path.join(DATA_DIR, "ameliore")
SOURCES = ("Consommation_Paris", "Consommation_Evry", "Population_Paris", "Population_Evry",
           "IRIS", "CSP", "Correspondance_CSP", "IRIS_Code_Postal")
# Décisions humaines de validation des doublons : jamais effacées.
A_CONSERVER = {"paires_a_valider_doublons.csv"}

AUDITS = [
    "mesure_conformite",
    "metrique_completude",
    "mesure_heterogeneite_granularite",
    "metrique_doublons_semantiques",
    "mesure_coherence",
]
# Ordre imposé : chaque amélioration repart des copies écrites par la précédente.
AMELIORATIONS = [
    "amelioration_conformite",
    "amelioration_heterogeneite",
    "amelioration_completude",
    "amelioration_coherence",
    "amelioration_doublons",
]


def verifier_sources():
    """Toutes les sources sont présentes avant de lancer quoi que ce soit."""
    absentes = [t for t in SOURCES if not os.path.isfile(os.path.join(DATA_DIR, f"{t}.csv"))]
    if absentes:
        raise FileNotFoundError(f"Sources absentes de {DATA_DIR} : {absentes}")
    print(f"{len(SOURCES)} sources présentes")


def activer_dags():
    """Vérifie que chaque DAG lancé existe et le sort de pause.

    Avec AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true (docker-compose), un DAG
    nouveau est en pause : l'exécution déclenchée resterait en attente pour toujours.
    """
    from airflow.models import DagModel

    a_lancer = ["etl_consommation_villes"] + AUDITS + AMELIORATIONS
    absents, actives = [], []
    for dag_id in a_lancer:
        modele = DagModel.get_dagmodel(dag_id)
        if modele is None:
            absents.append(dag_id)
        elif modele.is_paused:
            modele.set_is_paused(is_paused=False)
            actives.append(dag_id)
    if absents:
        raise ValueError(f"DAG introuvables dans Airflow (fichier absent de dags/ ou en erreur "
                         f"d'import) : {absents}")
    print(f"{len(a_lancer)} DAG présents ; sortis de pause : {actives or 'aucun'}")


def reinitialiser_copies():
    """Efface les copies corrigées et les journaux : les améliorations repartent des sources."""
    os.makedirs(AMELIORE_DIR, exist_ok=True)
    effaces = []
    for nom in os.listdir(AMELIORE_DIR):
        chemin = os.path.join(AMELIORE_DIR, nom)
        if os.path.isfile(chemin) and nom not in A_CONSERVER:
            os.remove(chemin)
            effaces.append(nom)
    print(f"{len(effaces)} fichier(s) effacé(s) ; conservés : {sorted(A_CONSERVER)}")


def lancer(dag_id, task_id, donnees):
    """Déclenche un DAG et attend sa fin ; échec si le DAG lancé échoue."""
    return TriggerDagRunOperator(
        task_id=task_id,
        trigger_dag_id=dag_id,
        conf={"donnees": donnees},
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )


with DAG(
    dag_id="pipeline_qualite",
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,  # Deux DAG Spark à la fois au plus.
    tags=["datascale", "pipeline"],
    description="ETL -> audit des sources -> améliorations -> ré-audit des données améliorées",
) as dag:
    with TaskGroup(group_id="preparation") as preparation:
        (PythonOperator(task_id="verifier_sources", python_callable=verifier_sources)
         >> PythonOperator(task_id="activer_dags", python_callable=activer_dags)
         >> PythonOperator(task_id="reinitialiser_copies", python_callable=reinitialiser_copies))

    with TaskGroup(group_id="etl") as etl:
        lancer("etl_consommation_villes", "etl_consommation_villes", "sources")

    with TaskGroup(group_id="audit_sources") as audit_sources:
        for dag_id in AUDITS:
            lancer(dag_id, dag_id, "sources")

    with TaskGroup(group_id="amelioration") as amelioration:
        etapes = [lancer(dag_id, dag_id, "sources") for dag_id in AMELIORATIONS]
        for amont, aval in zip(etapes, etapes[1:]):
            amont >> aval

    with TaskGroup(group_id="re_audit") as re_audit:
        for dag_id in AUDITS:
            lancer(dag_id, dag_id, "ameliorees")

    preparation >> etl >> audit_sources >> amelioration >> re_audit
