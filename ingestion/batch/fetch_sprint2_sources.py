"""Freeze official source snapshots and publish the METAR reports to local Kafka."""
import argparse
import gzip
import hashlib
import json
import subprocess
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data/raw/sprint2"
SOURCES = {
    "airports.csv": "https://davidmegginson.github.io/ourairports-data/airports.csv",
    "metars.xml.gz": "https://aviationweather.gov/data/cache/metars.cache.xml.gz",
}

def fetch(name, url):
    path = RAW / name
    metadata = path.with_suffix(path.suffix + ".json")
    if path.exists() and metadata.exists():
        info = json.loads(metadata.read_text(encoding="utf-8"))
        if hashlib.sha256(path.read_bytes()).hexdigest() != info["sha256"]:
            raise ValueError("Snapshot checksum mismatch: " + name)
        return info
    for attempt in range(3):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "AeroWatchLocalAcademic/1.0"})
            with urllib.request.urlopen(request, timeout=45) as response:
                data = response.read()
                if not data:
                    raise ValueError("Empty response")
                info = {"url": url, "retrieved_at": datetime.now(timezone.utc).isoformat(),
                        "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
            if name.endswith(".gz"):
                ET.fromstring(gzip.decompress(data))
            elif name.endswith(".xml"):
                ET.fromstring(data)
            else:
                if not data.startswith(b'"id"') and not data.startswith(b'id,'):
                    raise ValueError("Unexpected airports CSV header")
            tmp = path.with_suffix(path.suffix + ".part")
            tmp.write_bytes(data)
            tmp.replace(path)
            metadata.write_text(json.dumps(info, indent=2), encoding="utf-8")
            return info
        except (urllib.error.URLError, TimeoutError) as exc:
            if isinstance(exc, urllib.error.HTTPError) and exc.code not in (429, 500, 502, 503, 504):
                raise
            if attempt == 2:
                raise
            delay = 15 * (attempt + 1)
            if isinstance(exc, urllib.error.HTTPError):
                retry = exc.headers.get("Retry-After", "")
                if retry.isdigit():
                    delay = max(delay, int(retry))
            time.sleep(delay)

def publish(info, project, name="metars.xml.gz"):
    data = (RAW / name).read_bytes()
    reports = ET.fromstring(gzip.decompress(data) if name.endswith(".gz") else data).findall(".//METAR")
    if not reports:
        raise ValueError("No METAR reports in snapshot")
    messages = []
    for report in reports:
        payload = ET.tostring(report, encoding="unicode")
        fields = {child.tag: child.text for child in report}
        fields.update({"raw_payload": payload, "source_url": info["url"],
                       "retrieved_at": info["retrieved_at"], "snapshot_sha256": info["sha256"]})
        fields["event_id"] = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        messages.append(json.dumps(fields, ensure_ascii=True))
    kafka = ["docker", "compose", "-p", project, "exec", "-T", "kafka"]
    subprocess.run(kafka + ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
                   "--create", "--if-not-exists", "--topic", "aviation.weather.raw",
                   "--partitions", "1", "--replication-factor", "1"], check=True)
    subprocess.run(kafka + ["/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server",
                   "kafka:9092", "--topic", "aviation.weather.raw",
                   "--producer-property", "acks=all"],
                   input=("\n".join(messages) + "\n").encode("utf-8"), check=True)
    return len(messages)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="aerowatch-recette")
    parser.add_argument("--download-only", action="store_true")
    parser.add_argument("--historical-url", help="Official targeted XML METAR query, frozen separately")
    args = parser.parse_args()
    RAW.mkdir(parents=True, exist_ok=True)
    if args.historical_url:
        name = "metars_recent.xml"
        if not args.historical_url.startswith("https://aviationweather.gov/"):
            raise ValueError("Expected official Aviation Weather Center URL")
        info = fetch(name, args.historical_url)
        manifest = {name: info}
        if not args.download_only:
            manifest["published_metars"] = publish(info, args.project, name)
        print(json.dumps(manifest, indent=2))
        raise SystemExit(0)
    manifest = {name: fetch(name, url) for name, url in SOURCES.items()}
    if not args.download_only:
        manifest["published_metars"] = publish(manifest["metars.xml.gz"], args.project)
    print(json.dumps(manifest, indent=2))
