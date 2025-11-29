from kafka import KafkaConsumer
from opensearchpy import OpenSearch
import json
import sys

#opensearch connection
client = OpenSearch(
    hosts=[{'host': 'localhost', 'port': 9200}],
    http_compress=True,
    use_ssl=False,
    verify_certs=False,
    ssl_show_warn=False
)

index_name = "wikimedia"
if not client.indices.exists(index=index_name):
    client.indices.create(index=index_name)
    print(f" ('{index_name}')  has been created")
else:
    print(f"('{index_name}') already exists")


consumer = KafkaConsumer(
    'wikimedia.recentchange', # Wikimedia Producer topic
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    group_id='consumer-opensearch-demo',
    auto_offset_reset='earliest', 
    enable_auto_commit=False    
)

print("Streaming data to the database.")

try:
    for message in consumer:
        try:
            data = message.value
            unique_id = f"{message.topic}_{message.partition}_{message.offset}"
            response = client.index(
                index=index_name,
                body=data,
                id=unique_id 
            )
            if message.offset % 10 == 0:
                print(f" (ID: {unique_id}) -> User {data.get('user')}")
            consumer.commit()

        except Exception as e:
            print(f" Write Error: {e}")

except KeyboardInterrupt:
    print("\n Stopping...")
    consumer.close()
    sys.exit(0)