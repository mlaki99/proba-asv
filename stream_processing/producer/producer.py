# import os
# import time
# import hdfs
# import kafka.errors
# from kafka import KafkaProducer
# from hdfs import InsecureClient

# HDFS_NAMENODE = os.environ["HDFS_NAMENODE"]
# KAFKA_BROKERS = os.environ["KAFKA_BROKERS"]
# TOPIC = "chicagocrimes"

# while True:
#     try:
#         producer = KafkaProducer(bootstrap_servers=KAFKA_BROKERS.split(","))
#         print("Connected to Kafka!")
#         break
#     except kafka.errors.NoBrokersAvailable as e:
#         print(e)
#         time.sleep(3)

# client = InsecureClient(HDFS_NAMENODE)
# file_path = "/user/root/data-lake/raw/batch_data.csv"

# while True:
#     try:
#         client.status(file_path)
#         break
#     except Exception as e:
#         print("Invalid location")
#         time.sleep(3)

# print(f"Reading file: {file_path}")
# with client.read(file_path, encoding="utf-8", delimiter='\n') as reader:
#     print("File successfully opened.")
#     first_line = next(reader)  # Read the first line
#     column_names = first_line.strip().split(",")

#     for line in reader:

#         id = line.split(",")[0]

#         try:
#             data = line.strip().split(",")
#             row = dict(zip(column_names, data))

#             print(f'sending comment to kafka topic {TOPIC}')
#             print(row)

#             producer.send(TOPIC, key=bytes(id, 'utf-8'),
#                           value=bytes(row, 'utf-8'))
#             time.sleep(10)

#         except Exception as e:
#             print('Exception')
import os
import json
import time
from kafka import KafkaProducer
import pandas as pd

# Kafka konfiguracija
KAFKA_BROKERS = os.environ.get("KAFKA_BROKERS", "kafka1:19092,kafka2:19092")
TOPIC = "chicagocrimes"

# Kafka producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Učitaj CSV sa podacima
df = pd.read_csv("/data/Chicago_Crimes.csv")

# Slanje svakog reda u Kafka
for _, row in df.iterrows():
    data = row.to_dict()
    producer.send(TOPIC, value=data)
    time.sleep(0.1)  # male pauze da se ne preoptereti Kafka

producer.flush()
print("Svi podaci su poslati na Kafka topic:", TOPIC)


