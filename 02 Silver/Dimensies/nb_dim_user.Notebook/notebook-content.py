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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Users' (helper in het model, geen geladen tabel).
# Reproduceert de Power Query-logica (helper-query 'Users'):
#   OData.Feed(BC-ODataURL) -> Table.SelectRows([Name] = Bedrijf) -> PBI_Users uitvouwen
#   -> Table.SelectColumns({Name, User_Security_ID, User_Name, Full_Name})
# Bron  : Bronze-tabel bc_users (OData Company -> PBI_Users, ruwe kolomnamen)
# Doel  : Silver-tabel dim_user (wordt gelezen door nb_dim_artikel en nb_dim_offerte)
#
# Mapping modelnaam -> deltakolom
#   Name             -> name
#   User_Security_ID -> user_security_id
#   User_Name        -> user_name
#   Full_Name        -> full_name
#
# DAX-kolommen: geen (helper zonder berekende kolommen).

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
SOURCE_TABLE = "PBI_Users"
TARGET_TABLE = "dim_user"

src = spark.read.table(f"lh_bronze.bronze.{SOURCE_TABLE}")

# M: Table.SelectRows(..., each [Name] = Bedrijf).
# TODO: als bc_users enkel PBI_Users bevat zonder bedrijfsnaam-kolom 'Name', wordt het bedrijf als constante gezet.
if "Name" in src.columns:
    src = src.filter(F.col("Name") == BEDRIJF)
else:
    src = src.withColumn("Name", F.lit(BEDRIJF))

silver = src.select(
    F.col("Name").cast("string").alias("name"),
    F.col("User_Security_ID").cast("string").alias("user_security_id"),
    F.col("User_Name").cast("string").alias("user_name"),
    F.col("Full_Name").cast("string").alias("full_name"),
)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"lh_silver.silver.{TARGET_TABLE}"))

# Controle
print("bron (alle rijen):        ", spark.read.table(f"lh_bronze.bronze.{SOURCE_TABLE}").count())
print("silver:                   ", spark.read.table(f"lh_silver.silver.{TARGET_TABLE}").count())
print("dubbele user_security_id: ",
      silver.groupBy("user_security_id").count().filter("count > 1").count(),
      "(moet 0 zijn, anders vermenigvuldigen de joins in dim_artikel/dim_offerte rijen)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
