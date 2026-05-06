@echo off
echo --- Lancement de l'ETL Hive ---
docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000 -f /opt/hive/scripts/analysis.hql