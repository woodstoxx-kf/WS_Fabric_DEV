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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Bewakingscodes'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Bewakingscodes):
#   cmfrtAPIJobTasks -> filter jobNo = "TEMPLATE" -> SelectColumns -> hernoemen -> filter totaling = ""
#   -> Name = Bedrijf -> BudgetKey = Name-Code -> Budgetpost
# Bron  : cmfrtAPIJobTasks (bronze)
# Doel  : dim_bewakingscode
#
# Mapping modelnaam -> deltakolom
#   Name -> name | BudgetKey -> budget_key | Template_Code -> template_code (jobNo) | Code -> code (jobTaskNo)
#   Name.1 -> name_1 (description) | Totaling -> totaling | Budgetpost -> budgetpost
#
# DAX-kolommen: geen in Bewakingscodes.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.dim_bewakingscode"

src = spark.read.table("lh_bronze.bronze.cmfrtAPIJobTasks")

silver = (src
    # M: Table.SelectRows(each [jobNo] = "TEMPLATE")
    .filter(F.col("jobNo") == "TEMPLATE")
    .select(
        F.col("jobNo").cast("string").alias("template_code"),
        F.col("jobTaskNo").cast("string").alias("code"),
        F.col("description").cast("string").alias("name_1"),
        F.col("totaling").cast("string").alias("totaling"),
    )
    # M: Table.SelectRows(each [totaling] = ""); null valt weg (null = "" is niet waar)
    .filter(F.col("totaling") == "")
    .withColumn("name", F.lit(BEDRIJF))
    .withColumn("budget_key", F.concat_ws("-", F.col("name"), F.col("code")))
    # M: if Code = "100" or "300" then "100 - Plaatsing" else Code & " - " & Name.1
    .withColumn("budgetpost", F.when(F.col("code").isin("100", "300"), F.lit("100 - Plaatsing"))
                .otherwise(F.concat(F.col("code"), F.lit(" - "), F.col("name_1"))))
    .select("name", "budget_key", "template_code", "code", "name_1", "totaling", "budgetpost"))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron (alle rijen):        ", src.count())
print("bron (jobNo = TEMPLATE):  ", src.filter(F.col("jobNo") == "TEMPLATE").count())
print("silver:                   ", spark.read.table(TARGET_TABLE).count())
print("dubbele budget_key:       ", silver.groupBy("budget_key").count().filter("count > 1").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
