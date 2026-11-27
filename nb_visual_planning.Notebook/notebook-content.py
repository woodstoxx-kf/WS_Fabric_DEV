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
# Bron : lh_bronze.bronze.vp_visual_planning (nb_bronze_visual_planning, sinds 27/11/2026; voorheen dataflow df_visual_planning: CSV ';', codering 1252, koprij gepromoveerd,
#        alles als tekst)
# Doel : lh_silver.silver.visual_planning
#
# Mapping modelnaam -> deltakolom
#   Start date -> start_date          End date -> end_date
#   Event type -> event_type          Taaknaam -> taaknaam
#   Projectnr -> projectnr            Projecttype -> projecttype
#   Ref -> ref                        PL(Naam) (in bronze: PL_Naam_) -> pl_naam
#   Resource -> resource              Resource Naam -> resource_naam
#   Resource Group -> resource_group  Note -> note
#
# DAX-kolommen die nog moeten volgen: geen.

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.vp_visual_planning"  # geladen door nb_bronze_visual_planning (voorheen dataflow df_visual_planning)
TARGET_TABLE = "lh_silver.silver.visual_planning"

# Bronze bewaart alles als tekst. Datums uit Excel staan als 'yyyy-MM-dd HH:mm:ss'; datums uit de CSV-export staan
# in het formaat van Visual Planning (in het origineel gelezen met Nederlandse/Belgische landinstelling: dag eerst).
# Daarom worden enkele formaten geprobeerd; niet herkende datums worden null en worden gemeld.
# De Excel-export bevat datums als Excel-serienummer (getal zonder datumopmaak); die worden eerst omgezet.
DATUM_FORMATEN = [
    "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm", "yyyy-MM-dd",
    "dd/MM/yyyy HH:mm:ss", "dd/MM/yyyy HH:mm", "dd/MM/yyyy",
    "d/M/yyyy H:mm:ss", "d/M/yyyy H:mm", "d/M/yyyy",
    "dd-MM-yyyy HH:mm:ss", "dd-MM-yyyy HH:mm", "dd-MM-yyyy",
]


def als_tijdstip(kolom):
    # Excel-serienummer (bv. 45159 = 21/08/2023, fractie = tijd): dagen sinds 30/12/1899.
    # 25569 = aantal dagen tussen 30/12/1899 en 01/01/1970 (Unix-epoch).
    serienummer = F.expr(
        f"CASE WHEN trim(`{kolom}`) RLIKE '^[0-9]+([.][0-9]+)?$' "
        f"THEN timestamp_seconds(cast(round((try_cast(trim(`{kolom}`) as double) - 25569) * 86400) as bigint)) END")
    pogingen = [F.expr(f"try_to_timestamp(trim(`{kolom}`), '{fmt}')") for fmt in DATUM_FORMATEN]
    return F.coalesce(serienummer, *pogingen)


def als_geheel_getal(kolom):
    # M Int64.Type rondt af (half naar even); bround doet hetzelfde
    return F.bround(F.expr(f"try_cast(trim(`{kolom}`) as double)")).cast("long")


def meld_niet_herkend(df, bron_kolom, doel_kolom):
    n = df.filter(F.col(bron_kolom).isNotNull() & (F.trim(F.col(bron_kolom)) != "") & F.col(doel_kolom).isNull()).count()
    if n:
        print(f"Niet herkend in '{bron_kolom}': {n} waarden (worden null). Voorbeeld:")
        df.filter(F.col(bron_kolom).isNotNull() & F.col(doel_kolom).isNull()).select(bron_kolom).show(3, truncate=False)

src = spark.read.table(SOURCE_TABLE)

# De dataflow vervangt tekens die Delta niet toelaat in kolomnamen: 'PL(Naam)' wordt 'PL_Naam_'
PL_NAAM = next((c for c in ("PL(Naam)", "PL_Naam_") if c in src.columns), "PL(Naam)")

# M: Table.TransformColumnTypes (datetime, tekst, Projectnr Int64)
typed = src.select(
    als_tijdstip("Start date").alias("start_date"),
    als_tijdstip("End date").alias("end_date"),
    F.col("`Event type`").alias("event_type"),
    F.col("Taaknaam").alias("taaknaam"),
    als_geheel_getal("Projectnr").alias("projectnr"),
    F.col("Projecttype").alias("projecttype"),
    F.col("Ref").alias("ref"),
    F.col(f"`{PL_NAAM}`").alias("pl_naam"),
    F.col("Resource").alias("resource"),
    F.col("`Resource Naam`").alias("resource_naam"),
    F.col("`Resource Group`").alias("resource_group"),
    F.col("Note").alias("note"),
    F.col("`Start date`").alias("_start_tekst"),
    F.col("`End date`").alias("_end_tekst"),
)

# M: Table.SelectRows(each Text.Contains([Taaknaam], "TRAP") or Text.Contains([Taaknaam], "TREDE"))
# Text.Contains is hoofdlettergevoelig; Column.contains ook. Rijen met Taaknaam = null vallen weg (in M geeft dat een fout).
filtered = typed.filter(F.col("taaknaam").contains("TRAP") | F.col("taaknaam").contains("TREDE"))
meld_niet_herkend(filtered, "_start_tekst", "start_date")
meld_niet_herkend(filtered, "_end_tekst", "end_date")

# M: Table.TransformColumnTypes(Projectnr type text), na de Int64-conversie (dus zonder voorloopnullen/decimalen)
silver = (filtered
    .withColumn("projectnr", F.col("projectnr").cast("string"))
    .drop("_start_tekst", "_end_tekst"))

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
