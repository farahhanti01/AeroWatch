import json
import os
import time
from urllib.error import URLError
from urllib.request import urlopen
from prometheus_client import Counter, Gauge, start_http_server
from confluent_kafka import Producer
from pathlib import Path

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
messages_confirmes = Counter(
    "aerowatch_messages_confirmes_total",
    "Messages OpenSky confirmés par Kafka",
)
erreurs_collecte = Counter(
    "aerowatch_erreurs_collecte_total",
    "Cycles avec une erreur OpenSky ou Kafka",
)
derniere_publication = Gauge(
    "aerowatch_derniere_publication_timestamp_seconds",
    "Heure Unix de la dernière publication complète non vide",
)

def collect_once():
    with urlopen(URL, timeout=30) as response:
        data = json.load(response)

    states = data.get("states") or []
    delivery_errors = []

    def check_delivery(error, message):
        if error is not None:
            delivery_errors.append(str(error))
        else:
            messages_confirmes.inc()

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
        erreurs_collecte.inc()
        print(f"Publication incomplète : {pending} en attente, {len(delivery_errors)} en erreur.")
    else:
        if states:
            derniere_publication.set(time.time())
        print(f"Messages confirmés par Kafka : {len(states)}")
    if pending or delivery_errors:
        print(f"Publication incomplète : {pending} en attente, {len(delivery_errors)} en erreur.")
    else:
        print(f"Messages confirmés par Kafka : {len(states)}")
def lire_rejets_silver():
    fichier = Path("/app/data/delta/exports/stream_rejects.txt")
    try:
        return float(fichier.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return float("nan")


rejets_silver = Gauge(
    "aerowatch_rejets_silver",
    "Nombre de lignes en quarantaine dans le dernier traitement Silver du flux",
)
rejets_silver.set_function(lire_rejets_silver)
start_http_server(8000)
while True:
    try:
        collect_once()
        erreurs_collecte.inc() 
    except (URLError, TimeoutError, json.JSONDecodeError) as error:
        print(f"Erreur pendant l’appel OpenSky : {error}")

    print(f"Prochaine collecte dans {interval_seconds} secondes.")
    time.sleep(interval_seconds)