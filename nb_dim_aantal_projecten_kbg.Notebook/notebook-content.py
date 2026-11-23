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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Aantal projecten KBG' (incl. helper 'Aantal projecten KBG - Geen parket').
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel:
#   cmfrtAPIJobExtended -> filter Deelproject = true en Projecttype in (FLOORZ P, PARKET KL)
#   -> aantal per Hoofdproject (= Aantal Subprojecten)
#   -> left join 'Geen parket' (zelfde filter + Extra Status = "6-GEEN PARKET", aantal per Hoofdproject = Aantal Verloren)
#   -> Aantal Verloren null -> 0 -> Budgetsleutel = (Aantal Subprojecten - Aantal Verloren) / Aantal Subprojecten
#   -> Key = Bedrijf & Hoofdproject (zonder scheidingsteken)
# Bron  : lh_bronze.bronze.cmfrtAPIJobExtended
# Doel  : lh_silver.silver.dim_aantal_projecten_kbg (gelezen door nb_fct_budgetpost)
# Runvolgorde: onafhankelijk (enkel bronze); vóór nb_fct_budgetpost
#
# Mapping modelnaam -> deltakolom
#   Hoofdproject -> hoofdproject | Aantal Subprojecten -> aantal_subprojecten | Aantal Verloren -> aantal_verloren
#   Budgetsleutel -> budgetsleutel | Key -> key
#
# DAX-kolommen: geen in 'Aantal projecten KBG'.
# Opmerkingen:
#   - "6-GEEN PARKET" wordt exact (hoofdlettergevoelig) vergeleken, zoals in M.
#   - Key heeft geen "-" (bug B10, zonder effect in het model); bewust behouden zoals in M.
#   - M Table.NestedJoin koppelt ook null op null; daarom een null-veilige join op hoofdproject.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"  # M: parameter Bedrijf
SOURCE_TABLE = "lh_bronze.bronze.cmfrtAPIJobExtended"
TARGET_TABLE = "lh_silver.silver.dim_aantal_projecten_kbg"

src = spark.read.table(SOURCE_TABLE)

# M: SelectColumns + RenameColumns + filter Deelproject = true en Projecttype FLOORZ P / PARKET KL
kbg_sub = (src
    .select(
        F.col("cmfrtJOMainJobNo").cast("string").alias("hoofdproject"),
        F.col("cmfrtJOSubjob").cast("boolean").alias("deelproject"),
        F.col("cmfrtJOProjectType").cast("string").alias("projecttype"),
        F.col("cmfrtBACustomField12").cast("string").alias("extra_status"),
    )
    .filter((F.col("deelproject") == F.lit(True)) & F.col("projecttype").isin("FLOORZ P", "PARKET KL")))

# M: Table.Group op Hoofdproject, Table.RowCount -> Aantal Subprojecten
totaal = kbg_sub.groupBy("hoofdproject").agg(F.count(F.lit(1)).alias("aantal_subprojecten"))

# M (helper 'Aantal projecten KBG - Geen parket'): extra filter Extra Status = "6-GEEN PARKET"
verloren = (kbg_sub
    .filter(F.col("extra_status") == "6-GEEN PARKET")
    .groupBy("hoofdproject").agg(F.count(F.lit(1)).alias("aantal_verloren"))
    .withColumnRenamed("hoofdproject", "v_hoofdproject"))

silver = (totaal
    # M: NestedJoin (LeftOuter) op Hoofdproject + expand 'Aantal Subprojecten' als 'Aantal Verloren'
    .join(verloren, totaal["hoofdproject"].eqNullSafe(verloren["v_hoofdproject"]), "left")
    .drop("v_hoofdproject")
    # M: Table.ReplaceValue(null -> 0)
    .withColumn("aantal_verloren", F.coalesce(F.col("aantal_verloren"), F.lit(0)).cast("long"))
    .withColumn("aantal_subprojecten", F.col("aantal_subprojecten").cast("long"))
    # M: (Aantal Subprojecten - Aantal Verloren) / Aantal Subprojecten (Percentage.Type = decimaal getal 0..1)
    .withColumn("budgetsleutel",
                (F.col("aantal_subprojecten") - F.col("aantal_verloren")) / F.col("aantal_subprojecten"))
    # M: Key = Bedrijf & [Hoofdproject] (& met null geeft null in M; concat doet hetzelfde)
    .withColumn("key", F.concat(F.lit(BEDRIJF), F.col("hoofdproject")))
    .select("hoofdproject", "aantal_subprojecten", "aantal_verloren", "budgetsleutel", "key"))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle
out = spark.read.table(TARGET_TABLE)
print("deelprojecten FLOORZ P / PARKET KL:", kbg_sub.count())
print("dim_aantal_projecten_kbg:          ", out.count())
print("  dubbele hoofdproject (verwacht 0):", out.groupBy("hoofdproject").count().filter("count > 1").count())
print("  met budgetsleutel < 1:           ", out.filter(F.col("budgetsleutel") < 1).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
