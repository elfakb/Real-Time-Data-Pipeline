"""
Wikimedia Real-Time Data Pipeline Producer
Description:
    Connects to Wikimedia's global stream (SSE) and ingests real-time 
    edit events into Apache Kafka.
"""

import json
import requests
from kafka import KafkaProducer

requests.packages.urllib3.disable_warnings()

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8'),
    api_version=(0, 10, 1),
    compression_type='gzip',
    batch_size=32*1024,
    linger_ms=20,
    acks='all',
    retries=5
)


topic_name = 'wikimedia.recentchange'
url = 'https://stream.wikimedia.org/v2/stream/recentchange'
#topic created in kafka with name wikimedia.recentchange
# User-Agent spoofing to bypass 403
headers = {
    'User-Agent': 'ElifDataBot/1.0 (elif@yildiz.edu.tr)'
}

print("Wikimedia connecting to stream...")

def fetch_and_produce():
    try:
        with requests.get(url, headers=headers, stream=True, verify=False) as response:
            
            if response.status_code == 403:
                print("Error 403: Access Forbidden. Check User-Agent header.")
                return
            elif response.status_code != 200:
                print(f"Connection Error: {response.status_code}")
                return

            print("Connection Successful! ")

            for line in response.iter_lines():
                if line:
                    decoded_line = line.decode('utf-8')
                    
                    if decoded_line.startswith('data: '):
                        json_str = decoded_line[6:]
                        try:
                            data = json.loads(json_str)
                            producer.send(topic_name, value=data)
                            print(f" Wiki: {data.get('user')} -> {data.get('title')[:20]}...")
                            
                        except json.JSONDecodeError:
                            continue

    except KeyboardInterrupt:
        print("\nStopping the stream...")
    except Exception as e:
        print(f"Critical Error: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    fetch_and_produce()