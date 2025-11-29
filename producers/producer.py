from kafka import KafkaProducer
import json
import time

# Requiremens: pip install kafka-python

#sending data with kafka producer

producer = KafkaProducer(
    bootstrap_servers = ['localhost:9092'], #kafka server address
    value_serializer = lambda x: json.dumps(x).encode('utf-8'),
    api_version = (0,10,1)  # define kafka version

)

printf("Python Producer Started..")

#message topic
topic_name = 'first_topic' #topic created before

#to create topic in kafka
#docker exec -it kafka kafka-topics --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic first_topic

for i in range(1,11): #from 1 to 10
    message = {
        'id':i,
        'coin':'BTC',
        'price':45000 + i,
        'note':'Sent by Python'
    }
    producer.send(topic_name, value= message) # sending data to topic
    print(f"Message {i} sent: {message}")
    time.sleep(1) # wait for 1 second

#flush and close the producer
producer.flush()
producer.close()
print("All messages sent successfully.")

#how to create consumer
#docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic first_topic --from-beginning