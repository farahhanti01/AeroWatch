"""Inventory the actual Delta tables, including quality evidence and provenance."""
import json
from pathlib import Path
from pyspark.sql import SparkSession

BASE=Path("/app/data/delta")
OUT=BASE/"exports/operations/catalog.json"
spark=SparkSession.builder.appName("AeroWatch metadata catalog").config(
    "spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Explicit grain and lineage of the application-owned tables.
CONTRACTS={
    "bronze/opensky_history":("CSV row",["batch_num","seq_num"],["data/samples/opensky_aviation_dataset.csv"]),
    "bronze/opensky_stream":("Kafka message",["topic","partition","offset"],["kafka:opensky.states.raw"]),
    "bronze/cdc_alert_rules":("Kafka CDC record",["topic","partition","offset"],["postgres:public.alert_rules","kafka:aerowatch.public.alert_rules"]),
    "bronze/ourairports":("CSV airport row",["id"],["OurAirports official CSV snapshot"]),
    "bronze/metar":("Kafka report",["topic","partition","offset"],["AWC official XML","kafka:aviation.weather.raw"]),
    "silver/opensky_history":("valid historical row",["batch_num","seq_num"],["bronze/opensky_history"]),
    "silver/opensky_stream":("valid flux record",["offset"],["bronze/opensky_stream"]),
    "silver/opensky_observations":("unique position",["icao24","position_time"],["silver/opensky_history","silver/opensky_stream"]),
    "silver/airports":("airport",["airport_id"],["bronze/ourairports"]),
    "silver/metar":("station and UTC report",["station_id","observed_at"],["bronze/metar"]),
    "silver/flight_observations_enriched":("unique position",["observation_id"],["silver/opensky_observations","silver/airports","silver/metar","bronze/flink_events/enriched"]),
    "gold/opensky_hourly_kpis":("hour",["heure_utc"],["silver/opensky_observations"]),
    "gold/opensky_hourly_zone_kpis":("hour and zone",["heure_utc","latitude_sud","longitude_ouest"],["silver/opensky_observations"]),
    "gold/opensky_trajectory_segments":("segment",["icao24","debut_utc","fin_utc"],["silver/opensky_observations"]),
    "gold/opensky_trajectory_scores":("scored segment",["icao24","debut_utc","fin_utc"],["gold/opensky_trajectory_segments","MLflow:K-means trajectoires"]),
    "gold/dim_time":("UTC hour",["time_id"],["silver/flight_observations_enriched"]),
    "gold/dim_region":("one degree cell",["region_id"],["silver/flight_observations_enriched"]),
    "gold/dim_airport":("airport",["airport_id"],["silver/airports"]),
    "gold/dim_aircraft":("aircraft",["icao24"],["silver/flight_observations_enriched"]),
    "gold/fact_flight_observation":("unique position",["observation_id"],["silver/flight_observations_enriched"]),
    "gold/fact_air_traffic_hourly":("hour",["time_id"],["gold/fact_flight_observation"]),
    "gold/fact_flight_anomalies":("alert or scored segment",["anomaly_id"],["bronze/flink_events/alerts","gold/opensky_trajectory_scores","gold/fact_flight_observation"]),
    "gold/fact_flink_windows":("zone, event-time start, duration",["event_id"],["bronze/flink_events/traffic_windows"]),
    "gold/air_traffic_cube":("day/region/source and mask",["grouping_mask","jour_utc","region_id","source"],["gold/fact_flight_observation"]),
    "gold/air_traffic_rollup":("month/day/hour and mask",["grouping_mask","month_utc","jour_utc","time_id"],["gold/fact_flight_observation"]),
    "gold/air_traffic_grouping_sets":("region/airport and mask",["grouping_mask","region_id","airport_id"],["gold/fact_flight_observation"]),
    "gold/historical_motion_features":("consecutive three positions",["feature_id"],["gold/fact_flight_observation"]),
    "gold/historical_motion_scores":("scored historical window",["feature_id"],["gold/historical_motion_features","MLflow:historique geometrique"]),
}
for name in ("enriched","alerts","dlq","traffic_windows"):
    suffix={"enriched":"flights.enriched","traffic_windows":"traffic.windows"}.get(name,name)
    CONTRACTS[f"bronze/flink_events/{name}"]=("Flink result event",["event_id"],[f"kafka:aviation.{suffix}","kafka:opensky.states.raw","kafka:aerowatch.public.alert_rules"])
QUALITY={"silver/flight_observations_enriched":"enriched","silver/airports":"airports","silver/metar":"metar",
         "silver/opensky_history":"opensky_history","silver/opensky_stream":"opensky_stream","silver/opensky_observations":"opensky_observations"}
FIELD_DESCRIPTIONS={
    "icao24":"Identifiant hexadécimal de l'aéronef, potentiellement indirectement identifiable",
    "observation_id":"Clé métier ICAO24 et seconde UTC de position",
    "position_time":"Temps événementiel UTC en secondes Unix",
    "position_at":"Position UTC timestamp","latitude":"Latitude degrés","longitude":"Longitude degrés",
    "altitude_m":"Altitude mesurée en mètres, nullable","vitesse_m_s":"Vitesse mesurée m/s, nullable",
    "cap_deg":"Cap mesuré en degrés, nullable","estimated_ground_speed_mps":"Vitesse sol géodésique estimée m/s",
    "estimated_acceleration_mps2":"Accélération estimée entre deux vitesses m/s²",
    "bearing_deg":"Azimut géodésique initial en degrés","turn_deg":"Variation angulaire circulaire en degrés",
    "distance_km":"Distance géodésique en kilomètres","duration_s":"Durée du segment en secondes",
    "score_atypicite":"Distance standardisée au centroïde du cluster",
    "ingested_at":"Horodatage UTC d'ingestion dans Delta","source_timestamp":"Horodatage source CDC UTC",
    "kafka_timestamp":"Horodatage du message Kafka","source_offset":"Offset de provenance source",
    "grouping_mask":"Masque OLAP; les sous-totaux ne sont pas additionnables entre masques",
    "distinct_aircraft":"Nombre distinct au grain courant; non additif",
    "position_count":"Nombre de positions au grain courant",
    "speed_count":"Dénominateur de vitesse; positions disposant de vitesse mesurée",
    "speed_sum_mps":"Somme des vitesses mesurées m/s",
    "weather_age_s":"Âge du METAR associé, secondes",
    "key_bytes":"Clé Kafka originale nullable","value_bytes":"Valeur Kafka originale nullable",
    "is_tombstone":"Valeur Kafka null, y compris suppression CDC",
    "payload":"Payload brut reçu depuis Kafka"
}

def latest_quality(name):
    directory=BASE/"exports/quality"
    files=sorted(directory.glob(f"{name}_*.json"), key=lambda file:file.stat().st_mtime, reverse=True)
    if not files:
        return None
    value=json.loads(files[0].read_text(encoding="utf-8"))
    return {key:value.get(key) for key in ("status","utc","rows","checks")}

try:
    tables=[]
    for layer in ("bronze","silver","gold","quarantine"):
        for log in sorted((BASE/layer).rglob("_delta_log")):
            path=log.parent
            name=str(path.relative_to(BASE)).replace("\\","/")
            frame=spark.read.format("delta").load(str(path))
            history=spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version","timestamp").first()
            grain,keys,parents=CONTRACTS.get(name,("rejected candidate or transport rows",[],[]))
            if layer=="quarantine" and not parents:
                parents=["Silver quality gate or typed-source validation"]
            classification="restricted_aviation" if any(c in frame.columns for c in ("icao24","payload","callsign","key_bytes","observation_id","latitude_depart","feature_id")) else "internal_aggregate"
            if name in ("bronze/ourairports","silver/airports","gold/dim_airport"):
                classification="public_reference"
            if name=="bronze/cdc_alert_rules":
                classification="internal_configuration"
            tables.append({"table":name,"path":str(path.relative_to(BASE)),"layer":layer,"version":history.version,
                           "updated_at_utc":history.timestamp.isoformat()+"Z","rows":frame.count(),
                           "grain":grain,"business_key":keys,"lineage":parents,"owner":"Equipe AeroWatch (responsable de traitement à confirmer)",
                           "classification":classification,"retention":"Proposition: jusqu'à évaluation et période de recours validée; pas de purge automatique",
                           "quality":latest_quality(QUALITY[name]) if name in QUALITY else None,
                           "dictionary":[{"name":field.name,"type":field.dataType.simpleString(),"nullable":field.nullable,
                                          "description":FIELD_DESCRIPTIONS.get(field.name,"Champ "+field.name+" du contrat "+name)}
                                         for field in frame.schema.fields]})
    catalog={"schema_version":1,"tables":tables,"governance":{"policy":"docs/GOUVERNANCE.md",
              "kafka_retention_days_verified":7,"flink_dedup_event_time_hours":24,
              "data_publication":"Local, non public; droits sources et données personnelles à vérifier."}}
    OUT.parent.mkdir(parents=True,exist_ok=True)
    tmp=OUT.with_suffix(".tmp")
    tmp.write_text(json.dumps(catalog,ensure_ascii=False,indent=2),encoding="utf-8")
    tmp.replace(OUT)
    print("CATALOG_RESULT",len(tables),[(t["table"],t["rows"]) for t in tables])
finally:
    spark.stop()
