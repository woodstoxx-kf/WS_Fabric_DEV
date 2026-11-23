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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Visual Planning' (CSV-export).
# Bron : vp_visual_planning (ruwe kopie van de CSV-export, ';'-gescheiden, 12 kolommen, kolomnamen = koprij)
# Doel : visual_planning
#
# Mapping modelnaam -> deltakolom
#   Start date -> start_date          End date -> end_date
#   Event type -> event_type          Taaknaam -> taaknaam
#   Projectnr -> projectnr            Projecttype -> projecttype
#   Ref -> ref                        PL(Naam) -> pl_naam
#   Resource -> resource              Resource Naam -> resource_naam
#   Resource Group -> resource_group  Note -> note
#
# DAX-kolommen die nog moeten volgen: geen.

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.vp_visual_planning"  # TODO: bronze-tabel bestaat nog niet; naam aanpassen zodra de load er is
TARGET_TABLE = "lh_silver.silver.visual_planning"

src = spark.read.table(SOURCE_TABLE)

# M: Table.TransformColumnTypes (datetime, tekst, Projectnr Int64)
typed = src.select(
    F.col("`Start date`").cast("timestamp").alias("start_date"),
    F.col("`End date`").cast("timestamp").alias("end_date"),
    F.col("`Event type`").cast("string").alias("event_type"),
    F.col("Taaknaam").cast("string").alias("taaknaam"),
    F.col("Projectnr").cast("long").alias("projectnr"),
    F.col("Projecttype").cast("string").alias("projecttype"),
    F.col("Ref").cast("string").alias("ref"),
    F.col("`PL(Naam)`").cast("string").alias("pl_naam"),
    F.col("Resource").cast("string").alias("resource"),
    F.col("`Resource Naam`").cast("string").alias("resource_naam"),
    F.col("`Resource Group`").cast("string").alias("resource_group"),
    F.col("Note").cast("string").alias("note"),
)

# M: Table.SelectRows(each Text.Contains([Taaknaam], "TRAP") or Text.Contains([Taaknaam], "TREDE"))
# Text.Contains is hoofdlettergevoelig; Column.contains ook. Rijen met Taaknaam = null vallen weg (in M geeft dat een fout).
filtered = typed.filter(F.col("taaknaam").contains("TRAP") | F.col("taaknaam").contains("TREDE"))

# M: Table.TransformColumnTypes(Projectnr type text), na de Int64-conversie (dus zonder voorloopnullen/decimalen)
silver = filtered.withColumn("projectnr", F.col("projectnr").cast("string"))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron:           ", src.count())
print("na filter:      ", filtered.count())
print("visual_planning:", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
