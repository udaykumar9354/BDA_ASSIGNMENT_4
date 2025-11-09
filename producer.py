
from kafka import KafkaProducer
import time

TOPIC = "wiki-vote3"
BROKER = "localhost:9092"

def read_edges(file_path):
    with open(file_path, "r") as f:
        for line in f:
            if line.startswith("#") or line.startswith('F'):  
                continue
            parts = line.strip().split()
            if len(parts) == 2:
                yield parts[0], parts[1]

def produce_edges(file_path, delay=0.01):
    producer = KafkaProducer(bootstrap_servers=[BROKER])
    i = 0
    for src, dst in read_edges(file_path):
        message = f"{src},{dst}".encode("utf-8")
        producer.send(TOPIC, message)
        print(f"{i}:Sent: {src} -> {dst}")
        time.sleep(delay)
        i+=1
    producer.flush()
    print("Finished sending edges.")

if __name__ == "__main__":
    produce_edges("Wiki-Vote.txt", delay=0.001)