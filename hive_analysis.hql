
-- ═══════════════════════════════════════════════════════════════
-- Pipeline Twitter — Scripts Hive (HQL)
-- Projet 4 — Data Engineering
-- ═══════════════════════════════════════════════════════════════


-- ───────────────────────────────────────────────────────────────
-- 0. CONFIGURATION
-- ───────────────────────────────────────────────────────────────
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 1000;
SET mapreduce.job.reduces = 4;

SET hive.cbo.enable = true;
SET hive.compute.query.using.stats = true;
SET hive.stats.fetch.column.stats = true;


-- ───────────────────────────────────────────────────────────────
-- 1. CRÉATION DE LA TABLE RAW
-- ───────────────────────────────────────────────────────────────
CREATE DATABASE IF NOT EXISTS twitter_db;
USE twitter_db;

-- On utilise une table standard (non-external) pour laisser Hive créer le dossier
DROP TABLE IF EXISTS tweets_raw;
CREATE TABLE tweets_raw (
    tweet_id        BIGINT,
    user_handle     STRING,
    text            STRING,
    hashtags        ARRAY<STRING>,
    retweet_count   INT,
    like_count      INT,
    reply_count     INT,
    location_city   STRING,
    location_country STRING,
    latitude        DOUBLE,
    longitude       DOUBLE,
    sentiment_label STRING,
    language        STRING,
    created_at      STRING,
    source          STRING,
    is_retweet      BOOLEAN,
    follower_count  BIGINT,
    verified        BOOLEAN
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE;

-- CHARGEMENT : Toujours APRES la création de la table
LOAD DATA LOCAL INPATH '/opt/hive/data_in/' INTO TABLE tweets_raw;


-- ───────────────────────────────────────────────────────────────
-- 2. TABLE TRAITÉE (partitionnée par date et langue)
-- ───────────────────────────────────────────────────────────────
DROP TABLE IF EXISTS tweets_processed;
CREATE TABLE tweets_processed (
    tweet_id        BIGINT,
    user_handle     STRING,
    text            STRING,
    hashtags        ARRAY<STRING>,
    retweet_count   INT,
    like_count      INT,
    reply_count     INT,
    location_city   STRING,
    location_country STRING,
    latitude        DOUBLE,
    longitude       DOUBLE,
    sentiment_label STRING,
    source          STRING,
    is_retweet      BOOLEAN,
    follower_count  BIGINT,
    verified        BOOLEAN,
    tweet_hour      INT,
    engagement_rate DOUBLE
)
PARTITIONED BY (tweet_date STRING, language STRING)
STORED AS ORC
TBLPROPERTIES ("orc.compress"="SNAPPY");

-- Chargement avec transformations
INSERT OVERWRITE TABLE tweets_processed
PARTITION (tweet_date, language)
SELECT
    tweet_id,
    user_handle,
    LOWER(TRIM(text))                                                  AS text,
    hashtags,
    retweet_count,
    like_count,
    reply_count,
    location_city,
    location_country,
    latitude,
    longitude,
    sentiment_label,
    source,
    is_retweet,
    follower_count,
    verified,
    HOUR(CAST(created_at AS TIMESTAMP))                                AS tweet_hour,
    CASE
        WHEN follower_count > 0
        THEN ROUND((retweet_count + like_count + reply_count) * 100.0 / follower_count, 4)
        ELSE 0
    END                                                                AS engagement_rate,
    SUBSTR(created_at, 1, 10)                                          AS tweet_date,
    language
FROM tweets_raw
WHERE tweet_id IS NOT NULL
  AND text IS NOT NULL
  AND LENGTH(TRIM(text)) > 0;


-- ───────────────────────────────────────────────────────────────
-- 3. ANALYSE DE SENTIMENT
-- ───────────────────────────────────────────────────────────────

-- Répartition globale des sentiments
CREATE OR REPLACE VIEW v_sentiment_distribution AS
SELECT
    sentiment_label,
    COUNT(*)                                      AS nb_tweets,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pct,
    ROUND(AVG(like_count), 1)                    AS avg_likes,
    ROUND(AVG(retweet_count), 1)                 AS avg_retweets,
    ROUND(AVG(engagement_rate), 4)               AS avg_engagement
FROM tweets_processed
GROUP BY sentiment_label;

-- Sentiment par utilisateur suivi
CREATE OR REPLACE VIEW v_sentiment_by_user AS
SELECT
    user_handle,
    sentiment_label,
    COUNT(*)          AS nb_tweets,
    AVG(like_count)   AS avg_likes
FROM tweets_processed
GROUP BY user_handle, sentiment_label
ORDER BY user_handle, nb_tweets DESC;

-- Évolution du sentiment dans le temps
CREATE OR REPLACE VIEW v_sentiment_over_time AS
SELECT
    tweet_date,
    sentiment_label,
    COUNT(*) AS nb_tweets
FROM tweets_processed
GROUP BY tweet_date, sentiment_label
ORDER BY tweet_date;


-- ───────────────────────────────────────────────────────────────
-- 4. ANALYSE DE POPULARITÉ DES HASHTAGS
-- ───────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW v_hashtag_popularity AS
SELECT
    hashtag,
    COUNT(*)              AS nb_mentions,
    SUM(retweet_count)    AS total_retweets,
    SUM(like_count)       AS total_likes,
    ROUND(AVG(engagement_rate), 4) AS avg_engagement
FROM tweets_processed
LATERAL VIEW EXPLODE(hashtags) h AS hashtag
GROUP BY hashtag
ORDER BY nb_mentions DESC
LIMIT 50;

-- Top 10 hashtags par jour
-- Section 4 corrigée : Top 10 hashtags par jour
CREATE OR REPLACE VIEW v_trending_hashtags_daily AS
SELECT * FROM (
    SELECT
        tweet_date,
        hashtag,
        nb_mentions,
        total_likes,
        RANK() OVER (PARTITION BY tweet_date ORDER BY nb_mentions DESC) AS daily_rank
    FROM (
        SELECT
            tweet_date,
            hashtag,
            COUNT(*)           AS nb_mentions,
            SUM(like_count)    AS total_likes
        FROM tweets_processed
        LATERAL VIEW EXPLODE(hashtags) h AS hashtag
        GROUP BY tweet_date, hashtag
    ) inner_counts
) ranked
WHERE daily_rank <= 10;

-- ───────────────────────────────────────────────────────────────
-- 5. ANALYSE GÉOGRAPHIQUE
-- ───────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW v_geo_distribution AS
SELECT
    location_country,
    location_city,
    COUNT(*)                       AS nb_tweets,
    ROUND(AVG(latitude), 4)        AS avg_lat,
    ROUND(AVG(longitude), 4)       AS avg_lon,
    SUM(like_count)                AS total_likes,
    SUM(retweet_count)             AS total_retweets,
    -- Sentiment dominant par zone
    MAX(CASE WHEN sentiment_label = 'positif' THEN 1 ELSE 0 END) AS has_positive,
    MAX(CASE WHEN sentiment_label = 'negatif' THEN 1 ELSE 0 END) AS has_negative
FROM tweets_processed
WHERE location_country IS NOT NULL
GROUP BY location_country, location_city
ORDER BY nb_tweets DESC;


-- ───────────────────────────────────────────────────────────────
-- 6. ANALYSE DES TENDANCES PAR HEURE
-- ───────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW v_hourly_activity AS
SELECT
    tweet_hour,
    COUNT(*)              AS nb_tweets,
    AVG(like_count)       AS avg_likes,
    AVG(retweet_count)    AS avg_retweets,
    SUM(CASE WHEN sentiment_label = 'positif' THEN 1 ELSE 0 END) AS positifs,
    SUM(CASE WHEN sentiment_label = 'negatif' THEN 1 ELSE 0 END) AS negatifs
FROM tweets_processed
GROUP BY tweet_hour
ORDER BY tweet_hour;

-- ───────────────────────────────────────────────────────────────
-- 7. EXPORT VERS SNOWFLAKE (Formatage homogène)
-- ───────────────────────────────────────────────────────────────

-- Export Sentiment
DROP TABLE IF EXISTS export_sentiment_summary;
CREATE TABLE export_sentiment_summary
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
AS SELECT * FROM v_sentiment_distribution;

-- Export Hashtags
DROP TABLE IF EXISTS export_hashtag_popularity;
CREATE TABLE export_hashtag_popularity
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
AS SELECT * FROM v_hashtag_popularity;

-- Export Géo
DROP TABLE IF EXISTS export_geo_distribution;
CREATE TABLE export_geo_distribution
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
AS SELECT * FROM v_geo_distribution;

-- Export Tweets 
DROP TABLE IF EXISTS export_tweets_processed;
CREATE TABLE export_tweets_processed
ROW FORMAT DELIMITED 
FIELDS TERMINATED BY '|' -- <--- ON UTILISE LE PIPE COMME SÉPARATEUR DE COLONNES
STORED AS TEXTFILE
AS SELECT
    tweet_id, 
    user_handle, 
    text, 
    concat_ws(',', hashtags) AS hashtags_str, -- Les hashtags seront séparés par des virgules
    retweet_count, 
    like_count, 
    reply_count, 
    location_city, 
    location_country, 
    latitude, 
    longitude,
    sentiment_label, 
    tweet_hour, 
    engagement_rate, 
    tweet_date, 
    language
FROM tweets_processed;

-- Afin de récuperer que les donnée générées entre-temps
TRUNCATE TABLE tweets_raw;