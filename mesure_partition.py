import time
from confluent_kafka import Consumer, TopicPartition

TOPIC = "trades-bruts"
PARTITIONS = 3
DUREE = 60

consumer = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "mesure-partitions"})


def offsets():
    return [consumer.get_watermark_offsets(TopicPartition(TOPIC, p))[1] for p in range(PARTITIONS)]


avant = offsets()
print("Mesure pendant", DUREE, "secondes...")
time.sleep(DUREE)
apres = offsets()
consumer.close()

ecarts = [apres[p] - avant[p] for p in range(PARTITIONS)]
total = sum(ecarts)
print()
for p in range(PARTITIONS):
    part = ecarts[p] / total if total else 0
    print(f"Partition {p} : {ecarts[p]} messages ({part:.0%})")
print(f"Total : {total} messages, soit {total / DUREE:.0f} par seconde")