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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Offertes'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Offertes):
#   cmfrtWDSSalesHeaders -> filter documentType = "Quote" -> SelectColumns -> hernoemen -> 'Creatie op' als date
#   -> Bedrijf, Key, SalesKey -> join Users (LeftOuter) op systemCreatedBy = User_Security_ID -> Creatie door
# Bronnen: cmfrtWDSSalesHeaders (bronze) en dim_user (silver, nb_dim_user)
# Doel   : dim_offerte
#
# Mapping modelnaam -> deltakolom
#   Bedrijf -> bedrijf | Key -> key | SalesKey -> sales_key | Document -> document (no)
#   Klantnummer -> klantnummer | Klant -> klant | orderdatm -> orderdatm | Klantgroep -> klantgroep
#   productgroep -> productgroep | Verkoper -> verkoper | Documentdatum -> documentdatum
#   Contactnummer -> contactnummer | Status -> status | Project -> project | Aanbesteding -> aanbesteding
#   Calculator -> calculator | SF ID -> sf_id | Creatie op -> creatie_op | systemCreatedBy -> system_created_by
#   Omschrijving -> omschrijving | Creatie door -> creatie_door
#   Samengevoegd -> NIET overgenomen (bug B9: scheidingsteken "JobKey", kolom nergens gebruikt)
#
# DAX-kolommen: geen in Offertes (enkel measures: Offertebedrag, Totaalkost offerte, Marge Offerte, Slaagkans Care).

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.dim_offerte"

src = spark.read.table("lh_bronze.bronze.cmfrtWDSSalesHeaders")
users = spark.read.table("lh_silver.silver.dim_user").select(
    F.col("user_security_id").alias("usr_id"),
    F.col("full_name").alias("creatie_door"),
)

basis = (src
    # M: Table.SelectRows(each [documentType] = "Quote")
    .filter(F.col("documentType") == "Quote")
    .select(
        F.col("no").cast("string").alias("document"),
        F.col("billToCustomerNo").cast("string").alias("klantnummer"),
        F.col("billToName").cast("string").alias("klant"),
        F.col("orderDate").cast("timestamp").alias("orderdatm"),
        F.col("shortcutDimension1Code").cast("string").alias("klantgroep"),
        F.col("shortcutDimension2Code").cast("string").alias("productgroep"),
        F.col("salespersonCode").cast("string").alias("verkoper"),
        F.col("documentDate").cast("timestamp").alias("documentdatum"),
        F.col("billToContactNo").cast("string").alias("contactnummer"),
        F.col("cmfrtBAQuoteStatus").cast("string").alias("status"),
        F.col("cmfrtBAJobNo").cast("string").alias("project"),
        F.col("cmfrtBACustomField6").cast("string").alias("aanbesteding"),
        F.col("cmfrtBACustomField7").cast("string").alias("calculator"),
        F.col("cmfrtBACustomField11").cast("string").alias("omschrijving"),
        F.col("cmfrtWDSSFID").cast("string").alias("sf_id"),
        F.col("systemCreatedAt").cast("date").alias("creatie_op"),        # M: type date
        F.col("systemCreatedBy").cast("string").alias("system_created_by"),
    )
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("key", F.concat_ws("-", F.col("bedrijf"), F.col("document")))
    .withColumn("sales_key", F.concat_ws("-", F.col("bedrijf"), F.col("verkoper"))))

silver = (basis
    # M: NestedJoin Users (LeftOuter), uitvouwen Full_Name als 'Creatie door'
    .join(users, F.col("system_created_by") == F.col("usr_id"), "left").drop("usr_id")
    .select(
        "bedrijf", "key", "sales_key", "document", "klantnummer", "klant", "orderdatm", "klantgroep",
        "productgroep", "verkoper", "documentdatum", "contactnummer", "status", "project", "aanbesteding",
        "calculator", "sf_id", "creatie_op", "system_created_by", "omschrijving", "creatie_door",
    ))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron (alle rijen):        ", src.count())
print("bron (documentType=Quote):", basis.count())
print("silver:                   ", spark.read.table(TARGET_TABLE).count())
print("zonder creatie_door:      ", spark.read.table(TARGET_TABLE).filter(F.col("creatie_door").isNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
