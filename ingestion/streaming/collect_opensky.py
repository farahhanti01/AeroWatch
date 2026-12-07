import json
import math
import os
import time
from pathlib import Path
from urllib.request import urlopen
from prometheus_client import Counter, Gauge, start_http_server
from confluent_kafka import Producer

URL = os.getenv("OPENSKY_URL") or (
    "https://opensky-network.org/api/states/all"
    "?lamin=29&lomin=-13&lamax=36&lomax=-1"
)
TOPIC = "opensky.states.raw"
LIVE_EXPORT = Path("/app/data/delta/live/positions.json")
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

def export_positions(states):
    latest = {}
    for state in states:
        if len(state) < 10:
            continue
        icao24, callsign, _, position_time, _, longitude, latitude, altitude, _, speed = state[:10]
        if not icao24 or not isinstance(position_time, int) or position_time <= 0:
            continue
        if (
            not isinstance(latitude, (int, float)) or not -90 <= latitude <= 90
            or not isinstance(longitude, (int, float)) or not -180 <= longitude <= 180
        ):
            continue
        if icao24 in latest and latest[icao24]["position_time"] > position_time:
            continue
        latest[icao24] = {
            "icao24": icao24,
            "callsign": (callsign or "").strip(),
            "position_time": position_time,
            "latitude": latitude,
            "longitude": longitude,
            "altitude_m": altitude if isinstance(altitude, (int, float)) and math.isfinite(altitude) else None,
            "vitesse_m_s": speed if isinstance(speed, (int, float)) and math.isfinite(speed) else None,
        }

    document = {
        "publication_time": int(time.time()),
        "interval_seconds": interval_seconds,
        "aircraft": list(latest.values()),
    }
    LIVE_EXPORT.parent.mkdir(parents=True, exist_ok=True)
    temporary = LIVE_EXPORT.with_suffix(".tmp")
    temporary.write_text(json.dumps(document, allow_nan=False), encoding="utf-8")
    temporary.replace(LIVE_EXPORT)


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
        return

    if states:
        derniere_publication.set(time.time())
    print(f"Messages confirmés par Kafka : {len(states)}")
    export_positions(states)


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
    except (OSError, json.JSONDecodeError, BufferError) as error:
        erreurs_collecte.inc()
        print(f"Erreur pendant la collecte ou l’export OpenSky : {error}")

    print(f"Prochaine collecte dans {interval_seconds} secondes.")
    time.sleep(interval_seconds)
