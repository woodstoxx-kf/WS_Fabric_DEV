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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Meetstaat'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Meetstaat):
#   cmfrtAPIJobMeasureStates -> SelectColumns -> hernoemen (geen filters of joins)
# Bron  : cmfrtAPIJobMeasureStates (bronze)
# Doel  : fct_meetstaat
#
# Mapping modelnaam -> deltakolom
#   Job_No -> job_no (cmfrtMSJobNo) | Line_No -> line_no (cmfrtMSLineNo) | Line_SubType -> line_sub_type (cmfrtMSLineType)
#   Code -> code (cmfrtMSMSCode) | Margin -> margin | Nature_of_Contract -> nature_of_contract
#   Option -> option | Quantity -> quantity | Quote -> quote (cmfrtMSQuoteNo) | Total_Cost -> total_cost
#   Total_Price -> total_price | Unit_Cost -> unit_cost | Unit_Price -> unit_price
#   Unit_of_Measure_Code -> unit_of_measure_code
#
# DAX-kolommen: geen in Meetstaat.
# Opmerking: tabel wordt volgens de analyse (§7 punt 14) niet gebruikt in het rapport.

from pyspark.sql import functions as F

TARGET_TABLE = "lh_silver.silver.fct_meetstaat"

src = spark.read.table("lh_bronze.bronze.cmfrtAPIJobMeasureStates")

silver = src.select(
    F.col("cmfrtMSJobNo").cast("string").alias("job_no"),
    F.col("cmfrtMSLineNo").cast("long").alias("line_no"),
    F.col("cmfrtMSLineType").cast("string").alias("line_sub_type"),
    F.col("cmfrtMSMSCode").cast("string").alias("code"),
    F.col("cmfrtMSMargin").cast("double").alias("margin"),
    F.col("cmfrtMSNatureOfContract").cast("string").alias("nature_of_contract"),
    F.col("cmfrtMSOption").cast("boolean").alias("option"),
    F.col("cmfrtMSQuantity").cast("double").alias("quantity"),
    F.col("cmfrtMSQuoteNo").cast("string").alias("quote"),
    F.col("cmfrtMSTotalCost").cast("double").alias("total_cost"),
    F.col("cmfrtMSTotalPrice").cast("double").alias("total_price"),
    F.col("cmfrtMSUnitCost").cast("double").alias("unit_cost"),
    F.col("cmfrtMSUnitPrice").cast("double").alias("unit_price"),
    F.col("cmfrtMSUnitOfMeasureCode").cast("string").alias("unit_of_measure_code"),
)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron:                     ", src.count())
print("silver:                   ", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
