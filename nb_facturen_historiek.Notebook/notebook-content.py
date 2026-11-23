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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Facturen DBFACT' (historiek 2018-19, eenmalig).
# Bron : xl_facturen_dbfact (ruwe kopie van tabel 'Tabel2' uit factuurdata 18-19.xlsx)
# Doel : facturen_historiek
#
# Mapping modelnaam -> deltakolom
#   F_PROJECT -> f_project
#   IPL -> ipl
#   EPL -> epl
#   F_FACDAT -> f_facdat
#   R_FNUMMER -> r_fnummer
#   R_TOTAAL -> r_totaal
#
# DAX-kolommen die nog moeten volgen: geen.

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.xl_facturen_dbfact"  # TODO: bronze-tabel bestaat nog niet; naam aanpassen zodra de load er is
TARGET_TABLE = "lh_silver.silver.facturen_historiek"

src = spark.read.table(SOURCE_TABLE)

# M: Table.TransformColumnTypes(F_PROJECT Int64, IPL text, EPL text, F_FACDAT date, R_FNUMMER Int64, R_TOTAAL Int64)
# Let op: R_TOTAAL is in het model een Int64; een cast naar long kapt eventuele decimalen af (M zou afronden).
silver = src.select(
    F.col("F_PROJECT").cast("long").alias("f_project"),
    F.col("IPL").cast("string").alias("ipl"),
    F.col("EPL").cast("string").alias("epl"),
    F.col("F_FACDAT").cast("date").alias("f_facdat"),
    F.col("R_FNUMMER").cast("long").alias("r_fnummer"),
    F.col("R_TOTAAL").cast("long").alias("r_totaal"),
)
# TODO: als R_TOTAAL decimalen bevat, F.round() toepassen om M-gedrag (afronden) te evenaren.

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron:              ", src.count())
print("facturen_historiek:", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
