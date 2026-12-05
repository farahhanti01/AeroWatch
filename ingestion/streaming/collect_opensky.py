import json
import os
import time
from urllib.error import URLError
from urllib.request import urlopen

from confluent_kafka import Producer

URL = os.getenv("OPENSKY_URL") or (
    "https://opensky-network.org/api/states/all"
    "?lamin=29&lomin=-13&lamax=36&lomax=-1"
)
TOPIC = "opensky.states.raw"
interval_seconds = int(os.getenv("OPENSKY_INTERVAL_SECONDS", "300"))

producer = Producer({
    "bootstrap.servers": "kafka:9092",
    "acks": "all",
    "message.timeout.ms": 15000,
})


def collect_once():
    with urlopen(URL, timeout=30) as response:
        data = json.load(response)

    states = data.get("states") or []
    delivery_errors = []

    def check_delivery(error, message):
        if error is not None:
            delivery_errors.append(str(error))

    print(f"Observations reçues d’OpenSky : {len(states)}")

    for state in states:
        message = {"time": data["time"], "state": state}
        producer.produce(
            TOPIC,
            value=json.dumps(message).encode("utf-8"),
            on_delivery=check_delivery,
        )

    pending = producer.flush(20)
    if pending or delivery_errors:
        print(f"Publication incomplète : {pending} en attente, {len(delivery_errors)} en erreur.")
    else:
        print(f"Messages confirmés par Kafka : {len(states)}")


while True:
    try:
        collect_once()
    except (URLError, TimeoutError, json.JSONDecodeError) as error:
        print(f"Erreur pendant l’appel OpenSky : {error}")

    print(f"Prochaine collecte dans {interval_seconds} secondes.")
    time.sleep(interval_seconds)