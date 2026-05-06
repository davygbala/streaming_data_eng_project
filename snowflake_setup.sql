-- ═══════════════════════════════════════════════════════════════
-- Pipeline Twitter — Scripts Snowflake
-- Modélisation en Étoile + Chargement des Données
-- Projet 4 — Data Engineering
-- ═══════════════════════════════════════════════════════════════


-- ───────────────────────────────────────────────────────────────
-- 0. SETUP : DATABASE, SCHEMA, WAREHOUSE
-- ───────────────────────────────────────────────────────────────
CREATE DATABASE IF NOT EXISTS TWITTER_DW;
USE DATABASE TWITTER_DW;

CREATE SCHEMA IF NOT EXISTS STAR_SCHEMA;
USE SCHEMA STAR_SCHEMA;

CREATE WAREHOUSE IF NOT EXISTS TWITTER_WH
    WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND = 120
    AUTO_RESUME = TRUE
    COMMENT = 'Warehouse pour le pipeline Twitter';


-- ───────────────────────────────────────────────────────────────
-- 1. TABLES DE DIMENSION
-- ───────────────────────────────────────────────────────────────

-- DIM_USER : Informations sur les utilisateurs Twitter
CREATE OR REPLACE TABLE DIM_USER (
    user_sk         NUMBER AUTOINCREMENT PRIMARY KEY,  -- Clé de substitution
    user_handle     VARCHAR(100) NOT NULL,
    follower_count  BIGINT       DEFAULT 0,
    is_verified     BOOLEAN      DEFAULT FALSE,
    language        VARCHAR(10),
    created_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- DIM_HASHTAG : Catalogue des hashtags
CREATE OR REPLACE TABLE DIM_HASHTAG (
    hashtag_sk      NUMBER AUTOINCREMENT PRIMARY KEY,
    hashtag_text    VARCHAR(280) NOT NULL UNIQUE,
    category        VARCHAR(50)  DEFAULT 'GENERAL',  -- AI, TECH, ACTU, etc.
    created_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- DIM_LOCATION : Géographie
CREATE OR REPLACE TABLE DIM_LOCATION (
    location_sk     NUMBER AUTOINCREMENT PRIMARY KEY,
    city            VARCHAR(100),
    country         VARCHAR(100),
    continent       VARCHAR(50),
    latitude        FLOAT,
    longitude       FLOAT,
    UNIQUE (city, country)
);

-- DIM_TIME : Calendrier complet (heure x jour)
CREATE OR REPLACE TABLE DIM_TIME (
    time_sk         NUMBER AUTOINCREMENT PRIMARY KEY,
    full_date       DATE         NOT NULL,
    year            SMALLINT     NOT NULL,
    quarter         SMALLINT     NOT NULL,
    month           SMALLINT     NOT NULL,
    month_name      VARCHAR(20)  NOT NULL,
    week_of_year    SMALLINT,
    day_of_month    SMALLINT,
    day_of_week     SMALLINT,
    day_name        VARCHAR(20),
    hour_of_day     SMALLINT,
    is_weekend      BOOLEAN,
    UNIQUE (full_date, hour_of_day)
);

-- DIM_SENTIMENT : Référentiel des sentiments
CREATE OR REPLACE TABLE DIM_SENTIMENT (
    sentiment_sk    NUMBER AUTOINCREMENT PRIMARY KEY,
    sentiment_label VARCHAR(20)  NOT NULL UNIQUE,   -- positif, negatif, neutre
    sentiment_score FLOAT,                           -- -1.0 à +1.0
    color_code      VARCHAR(10),                     -- Pour dashboards
    description     VARCHAR(200)
);

-- Insertion des données de référence sentiment
INSERT INTO DIM_SENTIMENT (sentiment_label, sentiment_score, color_code, description) VALUES
    ('positif', 0.75,  '#2ECC71', 'Tweet avec tonalité positive, enthousiaste ou approbatrice'),
    ('negatif', -0.65, '#E74C3C', 'Tweet avec tonalité critique, mécontente ou alarmiste'),
    ('neutre',  0.00,  '#95A5A6', 'Tweet informatif sans tonalité émotionnelle marquée');


-- ───────────────────────────────────────────────────────────────
-- 2. TABLE DE FAIT
-- ───────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE FACT_TWEETS (
    -- Clé primaire
    tweet_sk            NUMBER AUTOINCREMENT PRIMARY KEY,
    tweet_id            BIGINT  NOT NULL UNIQUE,

    -- Clés étrangères (FK vers dimensions)
    user_sk             NUMBER  REFERENCES DIM_USER(user_sk),
    time_sk             NUMBER  REFERENCES DIM_TIME(time_sk),
    location_sk         NUMBER  REFERENCES DIM_LOCATION(location_sk),
    sentiment_sk        NUMBER  REFERENCES DIM_SENTIMENT(sentiment_sk),

    -- Contenu du tweet
    tweet_text          VARCHAR(560),
    source_app          VARCHAR(100),
    is_retweet          BOOLEAN DEFAULT FALSE,
    language            VARCHAR(10),

    -- Métriques (mesures)
    retweet_count       INT     DEFAULT 0,
    like_count          INT     DEFAULT 0,
    reply_count         INT     DEFAULT 0,
    engagement_rate     FLOAT   DEFAULT 0.0,

    -- Timestamps
    created_at          TIMESTAMP_NTZ,
    loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (time_sk, sentiment_sk);   -- Clustering pour optimiser les requêtes fréquentes

-- Table de jointure FAIT <-> HASHTAG (relation N:N)
CREATE OR REPLACE TABLE FACT_TWEET_HASHTAGS (
    tweet_sk        NUMBER REFERENCES FACT_TWEETS(tweet_sk),
    hashtag_sk      NUMBER REFERENCES DIM_HASHTAG(hashtag_sk),
    PRIMARY KEY (tweet_sk, hashtag_sk)
);


-- ───────────────────────────────────────────────────────────────
-- 3. STAGE EXTERNE (chargement depuis HDFS / S3)
-- ───────────────────────────────────────────────────────────────
-- Adapter avec vos propres credentials AWS/GCS/Azure
CREATE OR REPLACE STAGE TWITTER_STAGE
    URL = 's3://votre-bucket/hive-exports/'
    CREDENTIALS = (
        AWS_KEY_ID     = '<YOUR_ACCESS_KEY>',
        AWS_SECRET_KEY = '<YOUR_SECRET_KEY>'
    )
    FILE_FORMAT = (
        TYPE = 'CSV'
        FIELD_OPTIONALLY_ENCLOSED_BY = '"'
        SKIP_HEADER = 1
        NULL_IF = ('', 'NULL', 'null')
    );


-- ───────────────────────────────────────────────────────────────
-- 4. PROCÉDURES DE CHARGEMENT (COPY INTO)
-- ───────────────────────────────────────────────────────────────

-- Chargement DIM_LOCATION
COPY INTO DIM_LOCATION (city, country, latitude, longitude)
FROM (
    SELECT $3, $4, $5, $6
    FROM @TWITTER_STAGE/geo_distribution/
)
ON_ERROR = 'CONTINUE';

-- Chargement DIM_USER
COPY INTO DIM_USER (user_handle, follower_count, is_verified)
FROM (
    SELECT DISTINCT $2, $17, $18
    FROM @TWITTER_STAGE/tweets_processed/
)
ON_ERROR = 'CONTINUE';

-- Chargement DIM_HASHTAG
COPY INTO DIM_HASHTAG (hashtag_text)
FROM (
    SELECT DISTINCT $1
    FROM @TWITTER_STAGE/hashtag_popularity/
)
ON_ERROR = 'CONTINUE';

-- Remplissage DIM_TIME (génération du calendrier)
INSERT INTO DIM_TIME (full_date, year, quarter, month, month_name,
                      week_of_year, day_of_month, day_of_week, day_name, hour_of_day, is_weekend)
SELECT
    DATEADD(HOUR, SEQ4(), '2026-01-01'::TIMESTAMP)::DATE                    AS full_date,
    YEAR(DATEADD(HOUR, SEQ4(), '2026-01-01'))                               AS year,
    QUARTER(DATEADD(HOUR, SEQ4(), '2026-01-01'))                            AS quarter,
    MONTH(DATEADD(HOUR, SEQ4(), '2026-01-01'))                              AS month,
    MONTHNAME(DATEADD(HOUR, SEQ4(), '2026-01-01'))                          AS month_name,
    WEEKOFYEAR(DATEADD(HOUR, SEQ4(), '2026-01-01'))                         AS week_of_year,
    DAY(DATEADD(HOUR, SEQ4(), '2026-01-01'))                                AS day_of_month,
    DAYOFWEEK(DATEADD(HOUR, SEQ4(), '2026-01-01'))                         AS day_of_week,
    DAYNAME(DATEADD(HOUR, SEQ4(), '2026-01-01'))                            AS day_name,
    HOUR(DATEADD(HOUR, SEQ4(), '2026-01-01'))                               AS hour_of_day,
    DAYOFWEEKISO(DATEADD(HOUR, SEQ4(), '2026-01-01')) IN (6, 7)            AS is_weekend
FROM TABLE(GENERATOR(ROWCOUNT => 8760));  -- 365 jours × 24 heures


-- Chargement FACT_TWEETS
COPY INTO FACT_TWEETS (
    tweet_id, user_handle, tweet_text, retweet_count, like_count,
    reply_count, location_city, location_country, latitude, longitude,
    sentiment_label, engagement_rate, created_at -- On enlève source_app et language ici car ils sont gérés différemment
)
FROM (
    SELECT 
        $1,  -- tweet_id
        $2,  -- user_handle
        $3,  -- text
        $5,  -- retweet_count (le 4 est hashtags_str)
        $6,  -- like_count
        $7,  -- reply_count
        $8,  -- location_city
        $9,  -- location_country
        $10, -- latitude
        $11, -- longitude
        $12, -- sentiment_label
        $14, -- engagement_rate
        TO_TIMESTAMP($15) -- tweet_date (ou created_at si tu l'ajoutes)
    FROM @TWITTER_STAGE/tweets_processed/
)
ON_ERROR = 'CONTINUE';

-- Mise à jour des FK dans FACT_TWEETS
UPDATE FACT_TWEETS ft
SET
    user_sk     = u.user_sk,
    location_sk = l.location_sk,
    sentiment_sk= s.sentiment_sk,
    time_sk     = t.time_sk
FROM
    DIM_USER u,
    DIM_LOCATION l,
    DIM_SENTIMENT s,
    DIM_TIME t,
    (SELECT tweet_id, user_handle, location_city, location_country, sentiment_label,
            created_at::DATE AS d, HOUR(created_at) AS h
     FROM @TWITTER_STAGE/tweets_processed/) src
WHERE ft.tweet_id      = src.tweet_id
  AND u.user_handle    = src.user_handle
  AND l.city           = src.location_city
  AND l.country        = src.location_country
  AND s.sentiment_label= src.sentiment_label
  AND t.full_date      = src.d
  AND t.hour_of_day    = src.h;


-- ───────────────────────────────────────────────────────────────
-- 5. REQUÊTES ANALYTIQUES
-- ───────────────────────────────────────────────────────────────

-- KPI global
SELECT
    COUNT(DISTINCT tweet_id)               AS total_tweets,
    COUNT(DISTINCT user_sk)                AS utilisateurs_uniques,
    SUM(like_count)                        AS total_likes,
    SUM(retweet_count)                     AS total_retweets,
    ROUND(AVG(engagement_rate), 4)         AS engagement_moyen
FROM FACT_TWEETS;

-- Top 10 hashtags
SELECT
    h.hashtag_text,
    COUNT(fth.tweet_sk)   AS nb_tweets,
    SUM(ft.like_count)    AS total_likes
FROM FACT_TWEET_HASHTAGS fth
JOIN DIM_HASHTAG h    ON fth.hashtag_sk = h.hashtag_sk
JOIN FACT_TWEETS ft   ON fth.tweet_sk   = ft.tweet_sk
GROUP BY h.hashtag_text
ORDER BY nb_tweets DESC
LIMIT 10;

-- Répartition des sentiments par pays
SELECT
    l.country,
    s.sentiment_label,
    COUNT(*) AS nb_tweets,
    ROUND(AVG(ft.engagement_rate), 4) AS avg_engagement
FROM FACT_TWEETS ft
JOIN DIM_LOCATION  l ON ft.location_sk  = l.location_sk
JOIN DIM_SENTIMENT s ON ft.sentiment_sk = s.sentiment_sk
GROUP BY l.country, s.sentiment_label
ORDER BY l.country, nb_tweets DESC;

-- Activité par heure de la journée
SELECT
    t.hour_of_day,
    COUNT(*)              AS nb_tweets,
    AVG(ft.like_count)    AS avg_likes
FROM FACT_TWEETS ft
JOIN DIM_TIME t ON ft.time_sk = t.time_sk
GROUP BY t.hour_of_day
ORDER BY t.hour_of_day;

-- Évolution hebdomadaire du sentiment
SELECT
    t.year,
    t.week_of_year,
    s.sentiment_label,
    COUNT(*) AS nb_tweets
FROM FACT_TWEETS ft
JOIN DIM_TIME t      ON ft.time_sk      = t.time_sk
JOIN DIM_SENTIMENT s ON ft.sentiment_sk = s.sentiment_sk
GROUP BY t.year, t.week_of_year, s.sentiment_label
ORDER BY t.year, t.week_of_year;
