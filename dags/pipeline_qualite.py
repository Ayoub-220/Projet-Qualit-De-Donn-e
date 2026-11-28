"""DAG d'enchaînement : ETL -> audit -> amélioration -> ré-audit.

Un seul lancement exécute tout le processus qualité, dans l'ordre :
  1. ETL           : tables cibles (avec les prétraitements du mapping).
  2. Audit         : les 5 audits sur les sources d'origine -> output/audit_results/.
  3. Amélioration  : les 4 DAG d'amélioration, l'un après l'autre, car ils
                     partagent les copies corrigées de data/ameliore/.
  4. Ré-audit      : les 5 mêmes audits, lancés avec {"donnees": "ameliorees"} ;
                     ils lisent les copies corrigées -> output/audit_results_ameliorees/.

Chaque étape attend la fin de la précédente et s'arrête si un DAG échoue.
Le tableau de bord compare ensuite les deux audits.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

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
    "amelioration_doublons",
]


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
    etl = lancer("etl_consommation_villes", "etl", "sources")
    audits = [lancer(d, f"audit__{d}", "sources") for d in AUDITS]
    ameliorations = [lancer(d, f"amelioration__{d}", "sources") for d in AMELIORATIONS]
    re_audits = [lancer(d, f"re_audit__{d}", "ameliorees") for d in AUDITS]

    etl >> audits
    for audit in audits:
        audit >> ameliorations[0]
    for avant, apres in zip(ameliorations, ameliorations[1:]):
        avant >> apres
    ameliorations[-1] >> re_audits
