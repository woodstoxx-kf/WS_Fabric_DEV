# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "6b03991e-820c-4f8b-a8b3-2a5254e310a4",
# META       "known_lakehouses": [
# META         {
# META           "id": "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b"
# META         },
# META         {
# META           "id": "fb61a486-6ede-4b64-aa69-f1bfd11e02eb"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Fabric notebook (PySpark): Bronze -> Silver voor 'Productietermijn'.
# Bron : xl_productietermijn (ruwe kopie van tabel 'Productietermijn' uit Woodstoxx_levertermijnen_Afwerkingen_Parket_*.xlsm)
# Doel : productietermijn
#
# Mapping modelnaam -> deltakolom
#   Afwerking -> afwerking
#   Productietermijn in werkdagen -> productietermijn_in_werkdagen
#   Datum levering WXX -> datum_levering_wxx
#   Datum beschikbaar bij leverancier -> datum_beschikbaar_bij_leverancier
#     (sourceColumn in het model; niet in de M-typestap, dus als tekst behouden)
#
# DAX-kolommen die nog moeten volgen (afhankelijk van werkdagen + feestdagen -> dim_date / tabel feestdagen):
#   Leverdatum                    : vanaf vandaag de n-de werkdag (ma-vr), zonder datums uit feestdagen (soort 'standaard')
#   Leverdatum verweerde kleuren  : idem met feestdagen soort 'verweerde_kleuren'
#   Datum Levering                : 'verweerde' in afwerking -> Leverdatum verweerde kleuren, anders Leverdatum
#   Leverdatum WXX                : Datum Levering afgerond naar dinsdag/donderdag/volgende dinsdag

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.xl_productietermijn"  # TODO: bronze-tabel bestaat nog niet; naam aanpassen zodra de load er is
TARGET_TABLE = "lh_silver.silver.productietermijn"

src = spark.read.table(SOURCE_TABLE)

# M: Table.TransformColumnTypes(Afwerking text, Productietermijn in werkdagen Int64, Datum levering WXX date)
silver = src.select(
    F.col("Afwerking").cast("string").alias("afwerking"),
    F.col("`Productietermijn in werkdagen`").cast("long").alias("productietermijn_in_werkdagen"),
    F.col("`Datum levering WXX`").cast("date").alias("datum_levering_wxx"),
    F.col("`Datum beschikbaar bij leverancier`").cast("string").alias("datum_beschikbaar_bij_leverancier"),
)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron:           ", src.count())
print("productietermijn:", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
