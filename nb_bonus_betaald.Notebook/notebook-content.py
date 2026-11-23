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

# Fabric notebook (PySpark): Bronze -> Silver voor 'BetaaldeBonus'.
# Bron : xl_betaalde_bonus (ruwe kopie van tabel 'BetaaldeBonus' uit BetaaldeBonussen.xlsx)
# Doel : bonus_betaald
#
# Mapping modelnaam -> deltakolom
#   PL -> pl
#   Datum -> datum
#   Bedrag Uitbetaald -> bedrag_uitbetaald
#
# DAX die nog moet volgen: measure 'Uitbetaalde Bonus' (SUM van bedrag_uitbetaald) - measure, geen kolom.

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.xl_betaalde_bonus"  # TODO: bronze-tabel bestaat nog niet; naam aanpassen zodra de load er is
TARGET_TABLE = "lh_silver.silver.bonus_betaald"

src = spark.read.table(SOURCE_TABLE)

# M: Excel.Workbook + navigatie op tabel 'BetaaldeBonus' gebeurt in de bronze-load.
# M: Table.TransformColumnTypes(PL text, Datum date, Bedrag Uitbetaald number)
silver = src.select(
    F.col("PL").cast("string").alias("pl"),
    F.col("Datum").cast("date").alias("datum"),
    F.col("`Bedrag Uitbetaald`").cast("double").alias("bedrag_uitbetaald"),
)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron:         ", src.count())
print("bonus_betaald:", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
