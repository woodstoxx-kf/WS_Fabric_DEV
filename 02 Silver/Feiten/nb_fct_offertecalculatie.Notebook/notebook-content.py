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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Offertecalculatie'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Offertecalculatie):
#   cmfrtAPICalcSaveReduced -> SelectColumns -> filter Lijnsoort = "Ms-post" en Optie/Variant = "" -> hernoemen
# Bron  : cmfrtAPICalcSaveReduced (bronze)
# Doel  : fct_offertecalculatie
#
# Mapping modelnaam -> deltakolom
#   Document -> document (cmfrtCCSourceCode) | Lijn -> lijn (cmfrtCCLineNo) | Lijnsoort -> lijnsoort (cmfrtCCLineType)
#   Nummer -> nummer (cmfrtCCCode) | Omschrijving -> omschrijving | Aantal -> aantal | Eenheidsprijs -> eenheidsprijs
#   Regelbedrag -> regelbedrag (cmfrtCCTotalAmount) | Kostprijs -> kostprijs (cmfrtCCDirectUnitCost)
#   Totale Kostprijs -> totale_kostprijs (cmfrtCCTotalDirectCost) | Optie/Variant -> optie_variant
#   Bewakingscode -> bewakingscode (cmfrtCCJobTaskCode)
#
# DAX-kolommen: geen in Offertecalculatie.
# Opmerking: tabel wordt volgens de analyse (§7 punt 14) niet gebruikt in het rapport, maar wel door measures in Offertes.

from pyspark.sql import functions as F

TARGET_TABLE = "lh_silver.silver.fct_offertecalculatie"

src = spark.read.table("lh_bronze.bronze.cmfrtAPICalcSaveReduced")

silver = (src
    # M: Table.SelectRows(each [cmfrtCCLineType] = "Ms-post" and [cmfrtCCOptionVariant] = "")
    .filter((F.col("cmfrtCCLineType") == "Ms-post") & (F.col("cmfrtCCOptionVariant") == ""))
    .select(
        F.col("cmfrtCCSourceCode").cast("string").alias("document"),
        F.col("cmfrtCCLineNo").cast("long").alias("lijn"),
        F.col("cmfrtCCLineType").cast("string").alias("lijnsoort"),
        F.col("cmfrtCCCode").cast("string").alias("nummer"),
        F.col("cmfrtCCDescription").cast("string").alias("omschrijving"),
        F.col("cmfrtCCQuantity").cast("double").alias("aantal"),
        F.col("cmfrtCCUnitPrice").cast("double").alias("eenheidsprijs"),
        F.col("cmfrtCCTotalAmount").cast("double").alias("regelbedrag"),
        F.col("cmfrtCCDirectUnitCost").cast("double").alias("kostprijs"),
        F.col("cmfrtCCTotalDirectCost").cast("double").alias("totale_kostprijs"),
        F.col("cmfrtCCOptionVariant").cast("string").alias("optie_variant"),
        F.col("cmfrtCCJobTaskCode").cast("string").alias("bewakingscode"),
    ))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron (alle rijen):        ", src.count())
print("silver:                   ", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
