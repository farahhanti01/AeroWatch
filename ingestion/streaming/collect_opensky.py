import json
from urllib.request import urlopen

from confluent_kafka import Producer

URL = (
    "https://opensky-network.org/api/states/all"
    "?lamin=29&lomin=-13&lamax=36&l omax=-1"
).replace("l omax", "lomax")
TOPIC = "opensky.states.raw"

with urlopen(URL, timeout=30) as response:
    data = json.load(response)

states = data["states"] or []
print(f"Observations reçues d’OpenSky : {len(states)}")

if not states:
    raise SystemExit("Aucune observation reçue pour cette zone.")

producer = Producer({
    "bootstrap.servers": "kafka:9092",
    "acks": "all",
    "message.timeout.ms": 15000,
})

delivery_errors = []


def check_delivery(error, message):
    if error is not None:
        delivery_errors.append(str(error))


for state in states:
    message = {"time": data["time"], "state": state}
    producer.produce(
        TOPIC,
        value=json.dumps(message).encode("utf-8"),
        on_delivery=check_delivery,
    )

pending = producer.flush(20)

if pending or delivery_errors:
    reason = delivery_errors[0] if delivery_errors else "délai dépassé"
    raise SystemExit(f"Publication incomplète : {reason}")

print(f"Messages confirmés par Kafka : {len(states)}")