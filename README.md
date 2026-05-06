🚀 Pipeline de Streaming Twitter - Producteur Kafka (Projet 4)

Ce projet consiste en la mise en place d'un producteur de données en temps réel simulant un flux massif de tweets. Il est conçu pour alimenter un écosystème Big Data (Spark, Kafka Streams, Snowflake, etc.) afin de réaliser des analyses de sentiments, des suivis de tendances technologiques et des segmentations géographiques.

📋 Présentation du Projet

L'objectif est de simuler l'activité de comptes majeurs de la tech (@elonmusk, @openai, etc.) en générant des messages réalistes basés sur un pool de 200 hashtags spécialisés dans la Data, l'IA et le Cloud.

Points clés :

Simulation Réaliste : Utilisation de la bibliothèque Faker pour les données aléatoires et de templates de phrases contextuels.

Diversité linguistique : Support du français, de l'anglais et de l'arabe.

Enrichissement de données : Chaque tweet inclut des coordonnées GPS, des métriques d'engagement (likes, retweets) et un label de sentiment.

Haute Performance : Configuré pour envoyer jusqu'à des millions de messages avec une gestion fine des callbacks Kafka.

🏗️ Architecture Technique

Source : Script Python (Générateur de données).

Transport : Apache Kafka (Broker).

Format : Messages sérialisés en JSON (UTF-8).

Topics :

twitter-tweets : Flux principal des messages.

twitter-users : Informations sur les profils (optionnel).

🛠️ Installation et Configuration

1\. Prérequis

Python 3.8+

Un cluster Apache Kafka (local ou cloud) en cours d'exécution.

Les bibliothèques Python suivantes :

code

Bash

pip install kafka-python faker

2\. Démarrage de Kafka (Exemple local)

Assurez-vous que Zookeeper et Kafka sont lancés, puis créez le topic :

code

Bash

\# Création du topic

kafka-topics.sh --create --topic twitter-tweets --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

3\. Exécution du Producteur

code

Bash

python twitter\_producer.py

📊 Schéma des Données envoyées

Chaque message envoyé à Kafka suit cette structure JSON :

Champ	Description	Exemple

tweet\_id	Identifiant unique du tweet	4829302194

user\_handle	Compte utilisateur simulé	@googleai

text	Contenu du tweet avec hashtags	"Le futur de #AI passe par #Kafka ! 🚀"

sentiment\_label	Sentiment (positif, negatif, neutre)	positif

location\_city	Ville d'origine	Abidjan

hashtags	Liste des hashtags utilisés	\["#AI", "#Kafka"]

follower\_count	Nombre de followers au moment du tweet	1250000

created\_at	Timestamp ISO 8601	2024-03-20T14:30:00Z

⚙️ Paramétrage du Script

Dans le fichier twitter\_producer.py, vous pouvez modifier les variables suivantes :

KAFKA\_BOOTSTRAP\_SERVERS : Adresse de votre cluster.

SENTIMENT\_WEIGHTS : Ajustez la répartition (ex: plus de tweets positifs).

delay\_ms dans stream\_tweets() : Contrôle la vitesse d'envoi (débit).

HASHTAGS\_POOL : La liste complète des 200 hashtags pour l'analyse de niche.

🧪 Cas d'usage possibles (Next Steps)

Analyse en temps réel : Utiliser Spark Streaming pour compter les hashtags les plus populaires par minute.

Dashboard Géographique : Visualiser sur une carte les zones les plus actives (via Kibana ou Grafana).

Stockage Long Terme : Envoyer les données filtrées vers un Data Lakehouse (Snowflake/Databricks).

Projet : Data Engineering Streaming Pipeline n°4

