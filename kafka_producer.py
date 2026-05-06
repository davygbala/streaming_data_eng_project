"""
Pipeline de Streaming Twitter - Producteur Kafka
Projet 4 - Data Engineering
"""

import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer
from faker import Faker

fake = Faker('fr_FR')

# ─────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC_TWEETS = 'twitter-tweets'
TOPIC_USERS  = 'twitter-users'

# Groupes/utilisateurs à suivre (paramétrable)
TARGET_USERS = ['@elonmusk', '@openai', '@anthropic', '@googleai', '@meta_ai']

HASHTAGS_POOL = [ 
'#AI', '#MachineLearning', '#DataEngineering', '#BigData', '#Kafka', '#Snowflake', '#Python', '#Cloud', '#MLOps', '#LLM', '#DeepLearning', '#DataScience', '#Hive', '#Spark', '#ETL', '#DavyGbala', '#ArtificialIntelligence', '#GenAI', '#GenerativeAI', '#NLP', '#ComputerVision', '#NeuralNetworks', '#DataScientist', '#PyTorch', '#TensorFlow', '#ScikitLearn', '#Keras', '#OpenAI', '#ChatGPT', '#Anthropic', '#LargeLanguageModels', '#Transformers', '#PromptEngineering', '#AIEthics', '#AutoML', '#ReinforcementLearning', '#AIModels', '#Algorithm', '#PredictiveAnalytics', '#MachineIntelligence', '#Robotics', '#SmartTech', '#FutureOfAI', '#AIStrategy', '#AIResearch', '#AIInBusiness', '#FineTuning', '#VectorSearch', '#SemanticSearch', '#AGI', '#DataPipeline', '#DataWarehouse', '#DataLake', '#DataLakehouse', '#Databricks', '#ApacheSpark', '#ApacheKafka', '#DistributedSystems', '#DataArchitecture', '#DataOps', '#SQL', '#NoSQL', '#PostgreSQL', '#VectorDatabase', '#DataModeling', '#Backend', '#InfrastructureAsCode', '#Terraform', '#Kubernetes', '#Docker', '#StreamProcessing', '#BatchProcessing', '#Redis', '#DataMesh', '#DataFabric', '#ModernDataStack', '#DataQuality', '#DataGovernance', '#DataObservability', '#Hadoop', '#Airflow', '#DBT', '#DataIngestion', '#CloudComputing', '#AWS', '#Azure', '#GCP', '#GoogleCloud', '#Serverless', '#DevOps', '#SRE', '#CloudNative', '#HybridCloud', '#MultiCloud', '#Microservices', '#SoftwareEngineering', '#SysAdmin', '#CodingLife', '#WebServices', '#CloudArchitecture', '#TechStack', '#Scalability', '#CloudSecurity', '#AmazonWebServices', '#MicrosoftAzure', '#GoogleCloudPlatform', '#CloudStrategy', '#EdgeComputing', '#Virtualization', '#PrivateCloud', '#CloudData', '#PlatformEngineering', '#PythonProgramming', '#PyData', '#Coding', '#Developer', '#SoftwareDevelopment', '#Programming', '#OpenSource', '#GitHub', '#Git', '#CleanCode', '#FullStack', '#SoftwareEngineer', '#BackendDeveloper', '#Java', '#Scala', '#RustLang','#DavyGbala', '#Golang', '#DataAnalysis', '#AutomationScript', '#Linux', '#WebDev', '#API', '#Codeday', '#PythonCommunity', '#DevCommunity', '#SoftwareArchitecture', '#CodingBootcamp', '#ProgrammerLife', '#DataDriven', '#BusinessIntelligence', '#DataVisualization', '#Tableau', '#PowerBI', '#Analytics', '#Insights', '#DigitalTransformation', '#Innovation', '#TechTrends', '#FutureOfTech', '#DataPrivacy', '#CyberSecurity', '#InfoSec', '#TechCommunity', '#StartupLife', '#EnterpriseAI', '#BigDataAnalytics', '#DataStrategy', '#DecisionScience', '#KPI', '#Reporting', '#DataAnalytics', '#MarketIntelligence', '#DigitalStrategy', '#CustomerInsights', '#GrowthHacking', '#Statistics', '#Maths', '#DataLiteracy', '#TechInfluencer', '#CareerInTech', '#TechLead', '#EngineeringManager', '#DataExpert', '#LearnToCode', '#100DaysOfCode', '#BuildInPublic', '#TechEducation', '#DataCommunity', '#Mentor', '#Leadership', '#GrowthMindset', '#PersonalBranding', '#TechCareer', '#DevLife', '#WorkInTech', '#InnovationMindset', '#Consulting', '#TechTalk', '#Mentorship', '#Networking', '#ITExpert', '#TechNews', '#Entrepreneurship', '#DigitalNomad', '#TechSkills', '#CareerDevelopment', '#ProfessionalGrowth', '#LLMOps', '#PromptOps', '#VectorDB', '#RAG', '#Embeddings', '#FeatureStore', '#ModelMonitoring', '#DataContract', '#SemanticLayer', '#EdgeAI', '#QuantumComputing', '#Web3', '#Blockchain', '#Cryptography', '#EthicsInTech', '#SustainableIT', '#GreenIT', '#ExplainableAI', '#XAI', '#DataProduct', '#ReverseETL', '#DataMonetization', '#SyntheticData', '#PrivacyPreserving', '#FederatedLearning', '#LowCode', '#NoCode', '#Automation', '#Workflow', '#Efficiency', '#Tech', '#Science', '#Technology', '#Digital', '#Future', '#Intelligence', '#Software', '#Data', '#Information', '#Computing', '#Systems', '#Development', '#Expert', '#Trends', '#Modern', '#FastData', '#SmartData', '#GlobalTech', '#DeepTech' 
]

LOCATIONS = [
    ('Paris', 'France', 48.8566, 2.3522),
    ('Abidjan', "Côte d'Ivoire", 5.3599, -4.0083),
    ('Dakar', 'Sénégal', 14.7167, -17.4677),
    ('Casablanca', 'Maroc', 33.5731, -7.5898),
    ('Lagos', 'Nigeria', 6.5244, 3.3792),
    ('New York', 'USA', 40.7128, -74.0060),
    ('London', 'UK', 51.5074, -0.1278),
    ('Nairobi', 'Kenya', -1.2921, 36.8219),
]

SENTIMENTS = ['positif', 'negatif', 'neutre']
SENTIMENT_WEIGHTS = [0.55, 0.25, 0.20]


# ─────────────────────────────────────────────
# GÉNÉRATEUR DE TWEETS SIMULÉS
# ─────────────────────────────────────────────
def generate_tweet():
    """Génère un tweet fictif réaliste en utilisant le pool de 200 hashtags."""
    tweet_id    = fake.unique.random_int(min=1_000_000_000, max=9_999_999_999)
    user_handle = random.choice(TARGET_USERS)
    
    # On tire entre 2 et 5 hashtags pour être sûr que hashtags[0] et hashtags[1] existent
    # Cela permet de couvrir tous les templates sans erreur d'index.
    nb_hashtags = random.randint(2, 5)
    hashtags = random.sample(HASHTAGS_POOL, k=nb_hashtags)
    
    location    = random.choice(LOCATIONS)
    sentiment   = random.choices(SENTIMENTS, weights=SENTIMENT_WEIGHTS)[0]

    tweet_templates = {
        'positif': [
            f"Incroyable avancée dans le domaine {hashtags[0]} ! Le futur est déjà là 🚀",
            f"Vraiment impressionné par les derniers développements en {hashtags[0]}. Bravo ! 👏",
            f"Voici pourquoi {hashtags[0]} va révolutionner l'industrie tech avec {hashtags[1]} ✨",
            f"L'adoption de {hashtags[0]} change la donne pour les entreprises modernes 📈",
            f"Une pépite découverte aujourd'hui pour optimiser vos flux {hashtags[0]} 💎",
            f"Le mariage entre {hashtags[0]} et {hashtags[1]} est tout simplement brillant 🤝",
            f"Enfin des résultats concrets grâce à l'implémentation de {hashtags[0]} !",
            f"Quel plaisir de voir {hashtags[0]} gagner autant de maturité cette année 🌟",
            f"Le potentiel de {hashtags[0]} est sans limites, hâte de voir la suite !",
            f"Bravo aux équipes qui repoussent les frontières de {hashtags[0]} 🦾",
            f"Simple, efficace et puissant : voilà pourquoi j'adore {hashtags[0]} ⚡",
            f"Une masterclass sur {hashtags[0]} qui vient de sortir, foncez ! 🎓",
            f"L'impact de {hashtags[0]} sur notre productivité est bluffant 🚀",
            f"C'est le moment idéal pour se lancer dans {hashtags[0]} ! 🔥",
            f"Une solution élégante pour régler les soucis de {hashtags[0]} via {hashtags[1]}",
            f"L'innovation autour de {hashtags[0]} ne s'arrête jamais, j'adore cet écosystème",
            f"Nouveau record de performance battu grâce à {hashtags[0]} 🏆",
            f"La stack {hashtags[0]} + {hashtags[1]} est la plus robuste du moment 🛠️",
            f"Un grand pas en avant pour la communauté {hashtags[0]} aujourd'hui",
            f"Tellement hâte de partager mes résultats sur {hashtags[0]} avec vous !",
            f"Le futur de {hashtags[1]} passe définitivement par {hashtags[0]}",
            f"Une clarté incroyable dans l'exécution de ce projet {hashtags[0]}",
            f"Le gain de temps avec {hashtags[0]} est juste phénoménal ⏱️",
            f"Enfin un outil {hashtags[0]} qui répond vraiment aux besoins métiers",
            f"On assiste à une véritable démocratisation de {hashtags[0]}",
            f"Top 5 des raisons d'utiliser {hashtags[0]} en 2024 📝",
            f"Superbe intégration entre {hashtags[0]} et vos outils habituels",
            f"L'architecture derrière {hashtags[0]} est un modèle du genre 🏗️",
            f"Un vent de fraîcheur souffle sur le secteur {hashtags[0]}",
            f"Fier de contribuer à l'expansion de {hashtags[0]} 🌍",
            f"Les benchmarks pour {hashtags[0]} sont excellents, testez-le !",
            f"La courbe d'apprentissage de {hashtags[0]} en vaut vraiment la peine",
            f"Plus besoin de s'inquiéter pour {hashtags[1]} avec la puissance de {hashtags[0]}"
        ],
        'negatif': [
            f"Déçu par la qualité des outils {hashtags[0]}. On peut faire mieux...",
            f"Les problèmes de performance avec {hashtags[0]} persistent. Quelqu'un a une solution ?",
            f"Attention aux dérives de {hashtags[0]}, il faut plus de régulation ! ⚠️",
            f"Encore une panne majeure sur les services {hashtags[0]}... 😤",
            f"La complexité de {hashtags[0]} devient un frein à l'innovation",
            f"Trop de hype autour de {hashtags[1]}, on oublie les fondamentaux de {hashtags[0]}",
            f"Documentation quasi inexistante pour {hashtags[0]}, c'est frustrant",
            f"Le coût d'implémentation de {hashtags[0]} est beaucoup trop élevé 💸",
            f"Grosse déception sur la dernière mise à jour de {hashtags[0]}",
            f"Attention à la dette technique générée par {hashtags[0]} mal configuré",
            f"Marre de voir des outils {hashtags[0]} qui ne tiennent pas leurs promesses",
            f"L'empreinte carbone de {hashtags[0]} pose de vraies questions éthiques 🌍",
            f"Manque cruel de profils qualifiés pour gérer {hashtags[0]} correctement",
            f"Sécurité vulnérable sur {hashtags[0]}, faites vos mises à jour d'urgence !",
            f"L'interface de {hashtags[0]} est restée coincée en 2010...",
            f"Beaucoup trop de bugs sur le module {hashtags[0]} en ce moment",
            f"Le support client pour {hashtags[1]} et {hashtags[0]} est aux abonnés absents",
            f"On nous vend du rêve avec {hashtags[0]}, mais la réalité est différente",
            f"Encore un projet {hashtags[0]} qui part dans le mur par manque de vision",
            f"Les limites techniques de {hashtags[0]} sont vite atteintes en production",
            f"Incompatibilité majeure entre {hashtags[0]} et {hashtags[1]}, un cauchemar",
            f"On complexifie tout avec {hashtags[0]} sans réelle valeur ajoutée",
            f"Difficulté d'intégration de {hashtags[0]} dans l'existant",
            f"Le manque de transparence sur l'algorithme {hashtags[0]} est inquiétant",
            f"C'est la fin du buzz pour {hashtags[0]} ? Les chiffres baissent...",
            f"Erreur système critique lors du déploiement de {hashtags[0]}",
            f"Les biais dans {hashtags[0]} sont encore trop présents 🧐",
            f"Obsolescence rapide des outils dans l'écosystème {hashtags[0]}",
            f"Trop de marketing, pas assez de tech derrière {hashtags[0]}",
            f"Le processus de migration vers {hashtags[0]} est un enfer",
            f"Stagnation flagrante du développement de {hashtags[0]}",
            f"Une usine à gaz, voilà ce qu'est devenu {hashtags[0]}",
            f"Problèmes de scalabilité évidents sur {hashtags[0]} à haut volume"
        ],
        'neutre': [
            f"Nouvelle version de {hashtags[0]} disponible. Quels changements selon vous ?",
            f"Thread sur les différences entre {hashtags[0]} et {hashtags[1]} 🧵",
            f"Conférence sur {hashtags[0]} demain à 14h. Rejoignez-nous !",
            f"Comparatif objectif : {hashtags[0]} vs {hashtags[1]}, lequel choisir ?",
            f"État des lieux du marché {hashtags[0]} en cette fin de trimestre",
            f"Sondage : utilisez-vous {hashtags[0]} pour vos projets personnels ?",
            f"Retour d'expérience après 6 mois d'utilisation de {hashtags[0]}",
            f"Les 3 points clés à retenir sur la norme {hashtags[0]}",
            f"Comment configurer votre premier environnement {hashtags[0]} ? 🛠️",
            f"Analyse des tendances de recrutement pour {hashtags[0]}",
            f"Webinaire : maîtriser {hashtags[0]} en moins d'une heure",
            f"L'histoire de {hashtags[0]} : des origines à aujourd'hui",
            f"Discussion ouverte : quel avenir pour {hashtags[0]} dans 5 ans ?",
            f"Petit guide pour débuter sereinement avec {hashtags[0]}",
            f"L'impact de {hashtags[0]} sur les métiers de la data",
            f"Résumé de la doc officielle de {hashtags[0]} pour les pressés",
            f"On compare {hashtags[0]} et {hashtags[1]} dans le prochain podcast 🎙️",
            f"Quelles compétences pour devenir expert en {hashtags[0]} ?",
            f"Les alternatives open-source à {hashtags[0]} existent-elles ?",
            f"Mise en place d'une gouvernance autour de {hashtags[0]}",
            f"Questions/Réponses en direct sur {hashtags[0]} ce soir !",
            f"Voici la roadmap prévue pour {hashtags[0]} cette année",
            f"Le débat fait rage : {hashtags[0]} est-il indispensable ?",
            f"Étude de cas sur une implémentation réussie de {hashtags[0]}",
            f"Top 10 des librairies utiles pour {hashtags[0]}",
            f"Comprendre enfin le fonctionnement interne de {hashtags[0]}",
            f"Quelle stack choisir pour accompagner {hashtags[0]} ?",
            f"Podcast : interview avec un architecte spécialisé {hashtags[0]}",
            f"Les certifications {hashtags[0]} valent-elles le coup ?",
            f"Point technique sur les dernières API de {hashtags[0]}",
            f"Pourquoi {hashtags[0]} est devenu le standard du secteur",
            f"Exploration des fonctionnalités cachées de {hashtags[0]}",
            f"Davy Gbala nous parle de {hashtags[0]} dans son dernier article"
        ]
    }

    # Sélection du texte selon le sentiment
    base_text = random.choice(tweet_templates[sentiment])
    
    # On ajoute tous les hashtags sélectionnés à la fin du texte pour un look Twitter
    full_text = f"{base_text} {' '.join(hashtags)}"

    return {
        'tweet_id':       tweet_id,
        'user_handle':    user_handle,
        'text':           full_text,
        'hashtags':       hashtags,
        'retweet_count':  random.randint(0, 5000),
        'like_count':     random.randint(0, 15000),
        'reply_count':    random.randint(0, 500),
        'location_city':  location[0],
        'location_country': location[1],
        'latitude':       location[2],
        'longitude':      location[3],
        'sentiment_label': sentiment,
        'language':       random.choice(['fr', 'en', 'ar']),
        'created_at':     datetime.now(timezone.utc).isoformat(),
        'source':         random.choice(['Twitter for iPhone', 'Twitter Web App', 'TweetDeck']),
        'is_retweet':     random.random() < 0.3,
        'follower_count': random.randint(100, 5_000_000),
        'verified':       random.random() < 0.1,
    }


# ─────────────────────────────────────────────
# PRODUCTEUR KAFKA
# ─────────────────────────────────────────────
def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
        key_serializer=lambda k: str(k).encode('utf-8'),
        acks='all',
        retries=3,
    )


def on_send_success(record_metadata):
    print(f"[OK] Topic={record_metadata.topic} | Partition={record_metadata.partition} | Offset={record_metadata.offset}")


def on_send_error(exc):
    print(f"[ERROR] Erreur d'envoi : {exc}")


def stream_tweets(nb_tweets=None, delay_ms=500):
    """
    Publie des tweets en continu dans Kafka.
    nb_tweets=None  => boucle infinie (production)
    nb_tweets=N     => N tweets puis arrêt (tests)
    """
    producer = create_producer()
    count = 0

    print(f"Démarrage du producteur Kafka → {TOPIC_TWEETS}")
    print(f"Bootstrap servers : {KAFKA_BOOTSTRAP_SERVERS}")
    print("─" * 60)

    try:
        while nb_tweets is None or count < nb_tweets:
            tweet = generate_tweet()
            producer.send(
                TOPIC_TWEETS,
                key=tweet['tweet_id'],
                value=tweet
            ).add_callback(on_send_success).add_errback(on_send_error)

            count += 1
            if count % 100 == 0:
                producer.flush()
                print(f"[INFO] {count} tweets publiés...")

            time.sleep(delay_ms / 1000)

    except KeyboardInterrupt:
        print(f"\n[STOP] Arrêt manuel après {count} tweets.")
    finally:
        producer.flush()
        producer.close()
        print(f"[DONE] Total publié : {count} tweets.")


if __name__ == '__main__':
    # Mode simulation : 1000 000 tweets, 200ms entre chaque
    stream_tweets(nb_tweets=1000000, delay_ms=200)
