echo --- Extraction des donnees ---
docker cp hive-server:/opt/hive/data/warehouse/twitter_db.db/export_sentiment_summary/ .
docker cp hive-server:/opt/hive/data/warehouse/twitter_db.db/export_hashtag_popularity/ .
docker cp hive-server:/opt/hive/data/warehouse/twitter_db.db/export_geo_distribution/ .
docker cp hive-server:/opt/hive/data/warehouse/twitter_db.db/export_tweets_processed/ .