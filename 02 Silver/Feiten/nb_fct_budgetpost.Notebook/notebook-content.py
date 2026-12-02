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

# Fabric notebook (PySpark): Bronze -> Silver voor 'BudgetPosten'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel BudgetPosten).
# Bron  : cmfrtAPIJobPlanningLinesCalcExt (cmfrtAPIJobPlanningLinesCalcExt, kolomnamen zoals de BC-API),
#         dim_subproject_map (Job - Subprojecten), dim_aantal_projecten_kbg (Aantal projecten KBG)
# Doel  : Silver-tabel fct_budgetpost
# Runvolgorde: na nb_dim_subproject_map.py en nb_dim_aantal_projecten_kbg.py
#
# Mapping modelnaam -> deltakolom
#   Projectnummer -> projectnummer     Bewakingscode -> bewakingscode
#   Bronsoort -> bronsoort             Document Nr -> document_nr
#   Nummer (cmfrtJONo) -> cmfrtjono    Omschrijving -> omschrijving
#   Aantal -> aantal                   Budget Kosten -> budget_kosten
#   Budget Omzet -> budget_omzet       Type -> type
#   Omschrijving 2 -> omschrijving_2   Meetstaat regel -> meetstaat_regel
#   Meetstaatpost -> meetstaatpost     Boekingsdatum -> boekingsdatum (systemCreatedAt)
#   Bedrijf -> bedrijf                 Key -> key
#   Creatiedatum -> creatiedatum       Deelproject -> deelproject
#   Hoofdproject -> hoofdproject       Budgetsleutel -> budgetsleutel
#   Gecorrigeerd Bedrag -> gecorrigeerd_bedrag
#   BudgetKey -> budget_key            Bedrag -> bedrag
#
# DAX-kolom Middellijst = CALCULATE(DISTINCTCOUNT(Middellijst[Project]), FILTER(Middellijst, [Project] = [Projectnummer])):
#   hier berekend (beslissing E2): 1 als het project minstens één middellijstregel (fct_middellijst) heeft, anders leeg
#   (DISTINCTCOUNT op een lege tabel = BLANK). Runvolgorde: na nb_fct_middellijst.
#
# Verwacht van andere notebooks:
#   dim_subproject_map       : key, creatiedatum, deelproject, hoofdproject
#   dim_aantal_projecten_kbg : hoofdproject, budgetsleutel
#     (gebouwd door nb_dim_aantal_projecten_kbg.py; Budgetsleutel = (aantal - verloren) / aantal, 1 rij per hoofdproject)

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.cmfrtAPIJobPlanningLinesCalcExt"
TARGET_TABLE = "lh_silver.silver.fct_budgetpost"

# TODO: waarde controleren tegen de parameter Bedrijf (M: Bedrijf)
BEDRIJF = "Woodstoxx"

src = spark.read.table(SOURCE_TABLE)
sub = spark.read.table("lh_silver.silver.dim_subproject_map").select("key", "creatiedatum", "deelproject", "hoofdproject")
kbg = spark.read.table("lh_silver.silver.dim_aantal_projecten_kbg").select(
    F.col("hoofdproject").alias("kbg_hoofdproject"), "budgetsleutel")

df = (
    src
    # M: Table.SelectRows(each [cmfrtJOSourceType] = "Calculation")
    .filter(F.col("cmfrtJOSourceType") == "Calculation")
    # M: Table.SelectColumns + Table.RenameColumns
    .select(
        F.col("cmfrtJOJobNo").alias("projectnummer"),
        F.col("cmfrtJOJobTaskNo").alias("bewakingscode"),
        F.col("cmfrtJOSourceType").alias("bronsoort"),
        F.col("cmfrtJODocumentNo").alias("document_nr"),
        F.col("cmfrtJONo").alias("cmfrtjono"),
        F.col("cmfrtJODescription").alias("omschrijving"),
        F.col("cmfrtJOQuantity").cast("double").alias("aantal"),
        F.col("cmfrtJOTotalCostLCY").cast("double").alias("budget_kosten"),
        F.col("cmfrtJOTotalPriceLCY").cast("double").alias("budget_omzet"),
        F.col("cmfrtJOLineType").alias("type"),
        F.col("cmfrtJODescription2").alias("omschrijving_2"),
        F.col("cmfrtMSMeasureStatLineNo").cast("int").alias("meetstaat_regel"),
        F.col("cmfrtMSMeasureStateID").alias("meetstaatpost"),
        F.col("systemCreatedAt").cast("timestamp").alias("boekingsdatum"),
    )
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("key", F.concat_ws("-", "bedrijf", "projectnummer"))
    # M: NestedJoin Job - Subprojecten op Key (left outer) + expand Creatiedatum, Deelproject, Hoofdproject
    .join(sub, "key", "left")
    # M: NestedJoin Aantal projecten KBG op Hoofdproject (left outer) + expand Budgetsleutel
    # (M koppelt ook null op null: null-veilige join)
    .join(kbg, F.col("hoofdproject").eqNullSafe(F.col("kbg_hoofdproject")), "left")
    .drop("kbg_hoofdproject")
    # M: Table.ReplaceValue(null -> 1)
    .withColumn("budgetsleutel", F.coalesce(F.col("budgetsleutel").cast("double"), F.lit(1.0)))
    # M: if Bewakingscode = "950" then sleutel * prijs else sleutel * kost
    .withColumn(
        "gecorrigeerd_bedrag",
        F.when(F.col("bewakingscode") == "950", F.col("budgetsleutel") * F.col("budget_omzet"))
        .otherwise(F.col("budgetsleutel") * F.col("budget_kosten")),
    )
    .withColumn("budget_key", F.concat_ws("-", "bedrijf", "bewakingscode"))
    .withColumn("bedrag", F.col("budget_kosten") - F.col("budget_omzet"))
)

COLUMNS = [
    "budget_key", "bedrijf", "hoofdproject", "creatiedatum", "budgetsleutel", "gecorrigeerd_bedrag",
    "projectnummer", "bewakingscode", "bronsoort", "document_nr", "omschrijving", "aantal",
    "budget_kosten", "budget_omzet", "type", "omschrijving_2", "meetstaat_regel", "meetstaatpost",
    "boekingsdatum", "key", "bedrag", "deelproject", "cmfrtjono",
]
middellijst = (spark.read.table("lh_silver.silver.fct_middellijst")
    .filter(F.col("project").isNotNull())
    .select(F.col("project").alias("_ml_project")).distinct()
    .withColumn("middellijst", F.lit(1)))
df = df.join(middellijst, F.col("projectnummer") == F.col("_ml_project"), "left").drop("_ml_project")
COLUMNS.append("middellijst")
df = df.select(*COLUMNS)

(df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle: joins mogen het aantal rijen niet wijzigen
n_calc = src.filter(F.col("cmfrtJOSourceType") == "Calculation").count()
out = spark.read.table(TARGET_TABLE)
print("bron (alle rijen):      ", src.count())
print("bron (Calculation):     ", n_calc)
print("fct_budgetpost:         ", out.count())
print("zonder hoofdproject:    ", out.filter(F.col("hoofdproject").isNull()).count())
print("budgetsleutel = 1:      ", out.filter(F.col("budgetsleutel") == 1).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
