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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Resources'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Resources):
#   cmfrtAPIResources -> SelectColumns -> hernoemen (name, no, type) -> Name = Bedrijf
#   -> ResourceKey = Name-No -> cmfrtBACustomField1/2/EmailAddress hernoemen
# Bron  : cmfrtAPIResources (bronze)
# Doel  : dim_resource
#
# Mapping modelnaam -> deltakolom
#   Name -> name | ResourceKey -> resource_key | baseUnitOfMeasure -> base_unit_of_measure
#   Binnenwerk -> binnenwerk (cmfrtBACustomField1) | Buitenwerk -> buitenwerk (cmfrtBACustomField2)
#   E_Mail -> e_mail (cmfrtBAEmailAddress) | directUnitCost -> direct_unit_cost
#   genProdPostingGroup -> gen_prod_posting_group | Resource Naam -> resource_naam | No -> no
#   resourceGroupNo -> resource_group_no | Type -> type | unitCost -> unit_cost
#   vatProdPostingGroup -> vat_prod_posting_group
#
# DAX-kolommen: geen in Resources.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.dim_resource"

src = spark.read.table("lh_bronze.bronze.cmfrtAPIResources")

silver = (src.select(
        F.col("baseUnitOfMeasure").cast("string").alias("base_unit_of_measure"),
        F.col("cmfrtBACustomField1").cast("string").alias("binnenwerk"),
        F.col("cmfrtBACustomField2").cast("string").alias("buitenwerk"),
        F.col("cmfrtBAEmailAddress").cast("string").alias("e_mail"),
        F.col("directUnitCost").cast("double").alias("direct_unit_cost"),
        F.col("genProdPostingGroup").cast("string").alias("gen_prod_posting_group"),
        F.col("name").cast("string").alias("resource_naam"),
        F.col("no").cast("string").alias("no"),
        F.col("resourceGroupNo").cast("string").alias("resource_group_no"),
        F.col("type").cast("string").alias("type"),
        F.col("unitCost").cast("double").alias("unit_cost"),
        F.col("vatProdPostingGroup").cast("string").alias("vat_prod_posting_group"),
    )
    .withColumn("name", F.lit(BEDRIJF))                                    # M: Name = Bedrijf
    .withColumn("resource_key", F.concat_ws("-", F.col("name"), F.col("no")))
    .select(
        "name", "resource_key", "base_unit_of_measure", "binnenwerk", "buitenwerk", "e_mail", "direct_unit_cost",
        "gen_prod_posting_group", "resource_naam", "no", "resource_group_no", "type", "unit_cost",
        "vat_prod_posting_group",
    ))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron:                     ", src.count())
print("silver:                   ", spark.read.table(TARGET_TABLE).count())
print("dubbele resource_key:     ", silver.groupBy("resource_key").count().filter("count > 1").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
