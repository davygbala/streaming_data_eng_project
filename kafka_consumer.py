import json
import os
from confluent_kafka import Consumer, KafkaError

# CONFIGURATION
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_TWEETS = 'twitter-tweets'
GROUP_ID = 'hive-consumer-group'

# Modification du chemin vers 'data_out' (dossier local au projet)
def consume_and_write_to_hdfs(output_path='data_out'):
    # Crée le dossier s'il n'existe pas
    if not os.path.exists(output_path):
        os.makedirs(output_path)
        print(f"[INFO] Dossier '{output_path}' créé.")

    # Configuration du Consommateur
    conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    }

    consumer = Consumer(conf)
    consumer.subscribe([TOPIC_TWEETS])

    batch = []
    file_index = 0

    print(f"[START] Consommateur actif sur {TOPIC_TWEETS}")
    print(f"[INFO] Les fichiers seront écrits dans : {os.path.abspath(output_path)}")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"[ERROR] {msg.error()}")
                    break

            tweet = json.loads(msg.value().decode('utf-8'))
            batch.append(tweet)

            # Écriture par batch de 100
            if len(batch) >= 100:
                filepath = os.path.join(output_path, f"tweets_batch_{file_index:04d}.json")
                with open(filepath, 'w', encoding='utf-8') as f:
                    for t in batch:
                        f.write(json.dumps(t, ensure_ascii=False) + '\n')
                
                print(f"[WRITE] Fichier {filepath} ({len(batch)} tweets)")
                batch = []
                file_index += 1

    except KeyboardInterrupt:
        print("\n[STOP] Arrêt manuel.")
    finally:
        if batch:
            filepath = os.path.join(output_path, f"tweets_batch_{file_index:04d}.json")
            with open(filepath, 'w', encoding='utf-8') as f:
                for t in batch:
                    f.write(json.dumps(t, ensure_ascii=False) + '\n')
            print(f"[WRITE] Dernier batch sauvegardé dans {filepath}.")
        
        consumer.close()

if __name__ == '__main__':
    consume_and_write_to_hdfs()