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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Planning Werk' (Visual Planning Excel-export).
# Bron : vp_planning_werk (ruwe kopie van Excel.Workbook: Column1..Column6 + Name/Item/Kind/Hidden, eerste rij = koprij)
# Doel : planning_werk
#
# Mapping modelnaam -> deltakolom
#   Start date -> start_date          End date -> end_date
#   PL -> pl                          Resource -> resource
#   Taak -> taak                      Projectnr -> projectnr
#   exportVP -> export_vp             (M-kolom 'Item' met koprijwaarde 'exportVP')
#   Sheet -> sheet                    (M-kolom 'Kind' met koprijwaarde 'Sheet')
#   false -> hidden                   (M-kolom 'Hidden', kopwaarde FALSE; een kolom genaamd 'false' is niet bruikbaar)
#
# DAX-kolommen die nog moeten volgen: geen.

from pyspark.sql import functions as F
from pyspark.sql import Window

SOURCE_TABLE = "lh_bronze.bronze.vp_planning_werk"  # TODO: bronze-tabel bestaat nog niet; naam aanpassen zodra de load er is
TARGET_TABLE = "lh_silver.silver.planning_werk"

DATA_COLS = [f"Column{i}" for i in range(1, 7)]

src = spark.read.table(SOURCE_TABLE)

# M: Table.ExpandTableColumn(Bron, "Data", Column1..Column6) + Table.RemoveColumns({"Name"})
# De bronze-load kan de kolommen al uitgeklapt hebben; 'Name' wordt hier genegeerd.
# TODO: volgorde van rijen in de bronze-tabel is nodig voor PromoteHeaders; indien er geen volgorde is,
#       een rijnummer (_rij) in de load meegeven.
if "_rij" not in src.columns:
    src = src.withColumn("_rij", F.monotonically_increasing_id())
w = Window.orderBy("_rij")
numbered = src.withColumn("_n", F.row_number().over(w))

# M: Table.PromoteHeaders(..., [PromoteAllScalars=true]) -> eerste rij wordt kolomnamen
header = numbered.filter(F.col("_n") == 1).first()
names = {c: str(header[c]) for c in DATA_COLS}
body = numbered.filter(F.col("_n") > 1)
for old, new in names.items():
    body = body.withColumnRenamed(old, new)
# Koprijwaarden van Item/Kind/Hidden worden kolomnamen exportVP / Sheet / false
body = (body
    .withColumnRenamed("Item", "exportVP")
    .withColumnRenamed("Kind", "Sheet")
    .withColumnRenamed("Hidden", "false"))

# M: Table.TransformColumnTypes(Start date datetime, End date datetime, Resource/Taak/PL/Projectnr text)
# exportVP, Sheet blijven tekst; 'false' is boolean
# TODO: bij niet-ISO tekstdatums in de bron een to_timestamp(kolom, formaat) gebruiken.
silver = body.select(
    F.col("`Start date`").cast("timestamp").alias("start_date"),
    F.col("`End date`").cast("timestamp").alias("end_date"),
    F.col("PL").cast("string").alias("pl"),
    F.col("Resource").cast("string").alias("resource"),
    F.col("Taak").cast("string").alias("taak"),
    F.col("Projectnr").cast("string").alias("projectnr"),
    F.col("exportVP").cast("string").alias("export_vp"),
    F.col("Sheet").cast("string").alias("sheet"),
    F.col("`false`").cast("boolean").alias("hidden"),
)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron (incl. koprij):", spark.read.table(SOURCE_TABLE).count())
print("planning_werk:      ", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
