import great_expectations as gx
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("AeroWatch - Qualité Silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    silver = spark.read.format("delta").load(
        "/app/data/delta/silver/opensky_observations"
    )

    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="spark")
    asset = source.add_dataframe_asset(name="opensky_silver")
    definition = asset.add_batch_definition_whole_dataframe("observations")
    batch = definition.get_batch(batch_parameters={"dataframe": silver})

    latitude_valide = gx.expectations.ExpectColumnValuesToBeBetween(
        column="latitude", min_value=-90, max_value=90
    )

    regles = [
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="icao24", regex="^[0-9a-fA-F]{6}$"
        ),
        *[
            gx.expectations.ExpectColumnValuesToNotBeNull(column=colonne)
            for colonne in ["icao24", "position_time", "latitude", "longitude"]
        ],
        latitude_valide,
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="longitude", min_value=-180, max_value=180
        ),
        gx.expectations.ExpectCompoundColumnsToBeUnique(
            column_list=["icao24", "position_time"]
        ),
    ]

    echecs = []
    for regle in regles:
        resultat = batch.validate(regle)
        nom = type(regle).__name__
        colonne = getattr(regle, "column", None)
        libelle = f"{nom} ({colonne})" if colonne else nom
        print(f"{libelle} : {'OK' if resultat.success else 'ÉCHEC'}")
        if not resultat.success:
            echecs.append(libelle)

    if echecs:
        raise SystemExit("La table Silver a échoué aux contrôles qualité.")

    exemple_invalide = silver.limit(1).withColumn("latitude", F.lit(95.0))
    batch_test = definition.get_batch(
        batch_parameters={"dataframe": exemple_invalide}
    )
    if batch_test.validate(latitude_valide).success:
        raise SystemExit("Le contrôle aurait dû détecter la latitude 95.")

    print("Test réussi : la latitude 95 a été détectée comme invalide.")
finally:
    spark.stop()