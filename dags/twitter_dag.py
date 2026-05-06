import os
import shutil
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# --- CONFIGURATION ---
# Remplace bien par ton chemin réel
BASE_PATH = "/mnt/c/Users/PC/Documents/Perso/Data_Guy/data_eng/fode/FINAL_PROJECT/files"

# Liste des dossiers à nettoyer et à extraire
FOLDERS = [
    "export_tweets_processed",
    "export_hashtag_popularity",
    "export_sentiment_summary",
    "export_geo_distribution"
]

def clean_local_folders():
    """Supprime et recrée les dossiers d'export pour éviter les vieux fichiers."""
    for folder_name in FOLDERS:
        full_path = os.path.join(BASE_PATH, folder_name)
        if os.path.exists(full_path):
            shutil.rmtree(full_path)
        os.makedirs(full_path, exist_ok=True)
        print(f"Dossier nettoyé : {full_path}")

default_args = {
    'owner': 'DavyGbala',
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'twitter_full_pipeline',
    default_args=default_args,
    description='Pipeline ETL complet : Nettoyage -> Hive -> Extractions Multiples',
    schedule_interval=timedelta(minutes=10),
    start_date=datetime(2026, 5, 3),
    catchup=False
) as dag:

    # 1. NETTOYAGE
    clean_task = PythonOperator(
        task_id='clean_local_data',
        python_callable=clean_local_folders
    )

    # 2. TRANSFORMATION HIVE
    hive_task = BashOperator(
        task_id='hive_transformation',
        bash_command='docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /opt/hive/scripts/analysis.hql'
    )

    # 3. EXTRACTIONS MULTIPLES (En une seule tâche robuste)
    # On utilise && pour s'assurer que si une copie échoue, on le voit dans les logs
    extract_all_task = BashOperator(
        task_id='extract_all_csv_from_docker',
        bash_command=f"""
            docker cp hive-server:/opt/hive/data/warehouse/twitter_db.db/export_tweets_processed/. {BASE_PATH}/export_tweets_processed/ && \
            docker cp hive-server:/opt/hive/data/warehouse/twitter_db.db/export_hashtag_popularity/. {BASE_PATH}/export_hashtag_popularity/ && \
            docker cp hive-server:/opt/hive/data/warehouse/twitter_db.db/export_sentiment_summary/. {BASE_PATH}/export_sentiment_summary/ && \
            docker cp hive-server:/opt/hive/data/warehouse/twitter_db.db/export_geo_distribution/. {BASE_PATH}/export_geo_distribution/
        """
    )

    # --- LOGIQUE DE DÉPENDANCE ---
    clean_task >> hive_task >> extract_all_task