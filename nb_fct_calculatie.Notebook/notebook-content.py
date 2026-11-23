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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Calculatie'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Calculatie):
# alle regels van PlanningLinesCalcExt, enkel kolommen selecteren en hernoemen.
# Bron  : cmfrtAPIJobPlanningLinesCalcExt (cmfrtAPIJobPlanningLinesCalcExt, kolomnamen zoals de BC-API)
# Doel  : Silver-tabel fct_calculatie
# Runvolgorde: onafhankelijk (enkel bronze)
#
# Mapping modelnaam -> deltakolom
#   Project -> project                 Bewakingscode -> bewakingscode
#   Lijn -> lijn                       Document -> document
#   Type -> type                       Nummer -> nummer
#   Omschrijving -> omschrijving       Aantal -> aantal
#   Kostprijs -> kostprijs             Totale Kostprijs -> totale_kostprijs
#   Eenheidsprijs -> eenheidsprijs     Regelbedrag -> regelbedrag
#   Eenheid -> eenheid                 Documentdatum -> documentdatum
#   cmfrtJOLineType -> cmfrtjolinetype Meetstaatlijn -> meetstaatlijn
#   Meetstaatpost -> meetstaatpost
#
# Geen DAX-kolommen in deze tabel.

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.cmfrtAPIJobPlanningLinesCalcExt"
TARGET_TABLE = "lh_silver.silver.fct_calculatie"

src = spark.read.table(SOURCE_TABLE)

df = src.select(
    F.col("cmfrtJOJobNo").alias("project"),
    F.col("cmfrtJOJobTaskNo").alias("bewakingscode"),
    F.col("cmfrtJOLineNo").cast("long").alias("lijn"),
    F.col("cmfrtJODocumentNo").alias("document"),
    F.col("cmfrtJOType").alias("type"),
    F.col("cmfrtJONo").alias("nummer"),
    F.col("cmfrtJODescription").alias("omschrijving"),
    F.col("cmfrtJOQuantity").cast("double").alias("aantal"),
    F.col("cmfrtJOUnitCostLCY").cast("double").alias("kostprijs"),
    F.col("cmfrtJOTotalCostLCY").cast("double").alias("totale_kostprijs"),
    F.col("cmfrtJOUnitPriceLCY").cast("double").alias("eenheidsprijs"),
    F.col("cmfrtJOTotalPriceLCY").cast("double").alias("regelbedrag"),
    F.col("cmfrtJOUnitOfMeasureCode").alias("eenheid"),
    F.col("cmfrtJODocumentDate").cast("date").alias("documentdatum"),
    F.col("cmfrtJOLineType").alias("cmfrtjolinetype"),
    F.col("cmfrtMSMeasureStatLineNo").cast("long").alias("meetstaatlijn"),
    F.col("cmfrtMSMeasureStateID").alias("meetstaatpost"),
)

(df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

out = spark.read.table(TARGET_TABLE)
print("bron:           ", src.count())
print("fct_calculatie: ", out.count())
print("zonder project: ", out.filter(F.col("project").isNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
