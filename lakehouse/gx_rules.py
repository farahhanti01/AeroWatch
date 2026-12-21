"""Expectation rules shared by Spark publication and read-only snapshot validation."""

def coordinate_rules(gx):
    return [gx.expectations.ExpectColumnValuesToBeBetween(column="latitude", min_value=-90, max_value=90),
            gx.expectations.ExpectColumnValuesToBeBetween(column="longitude", min_value=-180, max_value=180)]


def rules_for(name):
    import great_expectations as gx
    e = gx.expectations
    if name in ("opensky_observations", "opensky_history", "opensky_stream"):
        rules = [e.ExpectColumnValuesToMatchRegex(column="icao24", regex="^[0-9a-fA-F]{6}$"),
                 *[e.ExpectColumnValuesToNotBeNull(column=c) for c in ("icao24", "position_time", "latitude", "longitude")],
                 *coordinate_rules(gx)]
        if name == "opensky_observations":
            rules = [e.ExpectTableRowCountToBeBetween(min_value=1), *rules,
                     e.ExpectCompoundColumnsToBeUnique(column_list=["icao24", "position_time"])]
        return rules
    if name == "airports":
        return [e.ExpectColumnValuesToBeUnique(column="airport_id"),
                e.ExpectColumnValuesToNotBeNull(column="airport_id"), *coordinate_rules(gx)]
    if name == "metar":
        return [e.ExpectCompoundColumnsToBeUnique(column_list=["station_id", "observed_at"]),
                e.ExpectColumnValuesToNotBeNull(column="observed_at"), *coordinate_rules(gx)]
    if name == "enriched":
        return [e.ExpectColumnValuesToBeUnique(column="observation_id"),
                e.ExpectColumnValuesToNotBeNull(column="observation_id"),
                e.ExpectColumnValuesToBeBetween(column="airport_distance_km", min_value=0, max_value=50),
                e.ExpectColumnValuesToBeBetween(column="weather_distance_km", min_value=0, max_value=100),
                e.ExpectColumnValuesToBeBetween(column="weather_age_s", min_value=0, max_value=7200)]
    raise ValueError(f"Unknown quality dataset {name}")


