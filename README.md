# 🐦 Pipeline de Streaming Twitter — Kafka + Hive + Snowflake

> \*\*Projet 4 — Data Engineering\*\*  
> Pipeline complet d'ingestion, traitement et analyse en temps réel de données Twitter.

\---

## 👥 Équipe

|Nom|Rôle|
|-|-|
|\[Membre 1]|Kafka — Producteur \& Consommateur|
|\[Membre 2]|Hive — Transformations \& Analyses|
|\[Membre 3]|Snowflake — Modélisation \& Chargement|
|\[Membre 4]|Dashboard Power BI \& Rapport|

\---

## 🏗️ Architecture du Pipeline

```
┌─────────────────────────────────────────────────────────────────┐
│                     PIPELINE TWITTER                            │
│                                                                 │
│  API Twitter / Simulation                                       │
│       │                                                         │
│       ▼                                                         │
│  ┌──────────┐    Topics Kafka     ┌──────────────┐              │
│  │  Kafka   │ ──────────────────► │     Hive     │              │
│  │ Producer │   twitter-tweets    │  (HDFS/ORC)  │              │
│  └──────────┘                     └──────┬───────┘              │
│                                          │ Export CSV           │
│                                          ▼                      │
│                                   ┌──────────────┐              │
│                                   │  Snowflake   │              │
│                                   │ (Star Schema)│              │
│                                   └──────┬───────┘              │
│                                          │                      │
│                                          ▼                      │
│                                   ┌──────────────┐              │
│                                   │  Power BI /  │              │
│                                   │   Superset   │              │
│                                   └──────────────┘              │
└─────────────────────────────────────────────────────────────────┘
```

\---

## 📁 Structure du Projet

```
projet4-twitter-pipeline/
│
├── kafka/
│   ├── kafka\_producer.py        # Producteur Kafka (tweets simulés)
│   └── kafka\_consumer.py        # Consommateur vers HDFS
│
├── hive/
│   └── hive\_analysis.hql        # Transformations + vues analytiques
│
├── snowflake/
│   └── snowflake\_setup.sql      # Modèle en étoile + chargement
│
├── dashboard/                   # Fichiers Power BI (.pbix)
│
├── docs/
│   ├── rapport\_final.docx       # Rapport complet
│   └── presentation.pptx        # Diapositives de soutenance
│
└── README.md
```

\---

## ⭐ Modèle en Étoile (Snowflake)

```
         DIM\_USER          DIM\_TIME
             │                │
             └────────┬───────┘
                      │
          DIM\_HASHTAG─┤  FACT\_TWEETS  ├─DIM\_LOCATION
                      │
                      └─DIM\_SENTIMENT
```

### Tables de Dimensions

|Table|Description|Clé|
|-|-|-|
|`DIM\_USER`|Utilisateurs Twitter suivis|`user\_sk`|
|`DIM\_HASHTAG`|Catalogue des hashtags|`hashtag\_sk`|
|`DIM\_LOCATION`|Géographie (ville, pays)|`location\_sk`|
|`DIM\_TIME`|Calendrier heure par heure|`time\_sk`|
|`DIM\_SENTIMENT`|Référentiel de sentiments|`sentiment\_sk`|

### Table de Fait

|Table|Description|
|-|-|
|`FACT\_TWEETS`|Tweets avec métriques (likes, RTs, engagement)|
|`FACT\_TWEET\_HASHTAGS`|Association tweet ↔ hashtag (N:N)|

\---

## 🚀 Démarrage Rapide

### Prérequis

```bash
# Python
pip install kafka-python faker

# Services (via Docker)
docker-compose up -d zookeeper kafka
```

### Lancement du Producer Kafka

```bash
cd kafka/
python kafka\_producer.py
```

### Lancement du Consumer

```bash
python kafka\_consumer.py
```

### Exécution des scripts Hive

```bash
hive -f hive/hive\_analysis.hql
```

### Chargement Snowflake

```sql
-- Exécuter dans Snowflake Worksheet
source snowflake/snowflake\_setup.sql
```

\---

## 📊 Analyses Réalisées

* **Analyse de sentiment** — répartition positif/négatif/neutre par utilisateur
* **Popularité des hashtags** — Top 50 hashtags + évolution quotidienne
* **Tendances géographiques** — Distribution mondiale des tweets
* **Activité temporelle** — Heures de pointe, évolution hebdomadaire
* **Taux d'engagement** — (likes + RTs + réponses) / followers × 100

\---

## 🛠️ Stack Technique

|Composant|Technologie|
|-|-|
|Streaming|Apache Kafka 3.x|
|Traitement|Apache Hive 3.x|
|Entrepôt|Snowflake (free trial)|
|Langage|Python 3.11|
|Visualisation|Power BI / Apache Superset|
|Orchestration|Apache Airflow (optionnel)|

\---

## 📎 Liens

* 📄 [Rapport complet](docs/rapport_final.docx)
* 📊 [Présentation](docs/presentation.pptx)
* 🐦 [Dataset Twitter simulé](data/)

