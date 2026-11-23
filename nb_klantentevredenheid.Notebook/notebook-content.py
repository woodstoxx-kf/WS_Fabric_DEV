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
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Fabric notebook (PySpark): Bronze -> Gold voor 'Klantentevredenheid Submission'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel:
#   Salesforce.Data(...){[Name="Klantentevredenheid_Submission__c"]}[Data]
#   -> Table.SelectRows(each [Project__c] <> null)
# Bron  : Bronze-tabel sf_klantentevredenheid_submission (ruwe kopie van het Salesforce-object,
#         geladen door een pipeline Copy-activiteit met de Salesforce-connector)
# Doel  : Gold-tabel fact_klantentevredenheid (Direct Lake)

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.`Klantentevredenheid Submission`"
TARGET_TABLE = "lh_silver.silver.fact_klantentevredenheid"

# Kolommen en types zoals in het huidige semantisch model
COLUMNS = {
    "Id": "string",
    "OwnerId": "string",
    "IsDeleted": "boolean",
    "Name": "string",
    "CurrencyIsoCode": "string",
    "CreatedDate": "timestamp",
    "CreatedById": "string",
    "LastModifiedDate": "timestamp",
    "LastModifiedById": "string",
    "SystemModstamp": "timestamp",
    "LastViewedDate": "timestamp",
    "LastReferencedDate": "timestamp",
    "Afspraak__c": "string",
    "Project__c": "string",
    "Email__c": "string",
    "klantentevredenheid_opmerkingen__c": "string",
    "klantentevredenheid_oplevering__c": "string",
    "klantentevredenheid_opvolging_contact__c": "string",
    "klantentevredenheid_opvolging_salesteam__c": "string",
    "klantentevredenheid_opvolging_project__c": "string",
    "Score__c": "string",
}

src = spark.read.table(SOURCE_TABLE)

gold = (
    src
    # M: Table.SelectRows(..., each [Project__c] <> null). Lege tekst is in M ook <> null, dus enkel op null filteren.
    .filter(F.col("Project__c").isNotNull())
    .select([F.col(name).cast(dtype).alias(name) for name, dtype in COLUMNS.items()])
    # Salesforce kan dubbele records leveren bij incrementele laden: bewaar de laatste per Id
    .dropDuplicates(["Id"])
)

(gold.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle tegenover de bron
print("bron (alle rijen):        ", src.count())
print("bron (Project__c <> null):", src.filter(F.col("Project__c").isNotNull()).count())
print("gold:                     ", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
