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

# Fabric notebook (PySpark): Bronze -> Silver voor 'ProjectPosten'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel ProjectPosten).
# 'ProjectPosten (2)' is identiek (+ Key = Bedrijf-Nummer) en wordt hier niet apart gebouwd:
#   de sleutel 'item_key' volstaat; samenvoegen tot één fct_projectpost (zie analyse §8).
# Bron  : cmfrtAPIJobLedgerEntries (cmfrtAPIJobLedgerEntries, kolomnamen zoals de BC-API),
#         dim_subproject_map (Job - Subprojecten), dim_artikel (Items)
# Doel  : Silver-tabel fct_projectpost
# Runvolgorde: na nb_dim_subproject_map.py en nb_dim_artikel.py
#
# Mapping modelnaam -> deltakolom
#   Projectnummer -> projectnummer          Boekingsdatum -> boekingsdatum
#   Document Nr -> document_nr              Type -> type
#   Nummer -> nummer                        Omschrijving 1 -> omschrijving_1
#   Omschrijving 2 -> omschrijving_2        Omschrijving -> omschrijving (oms. 1 + " " + oms. 2)
#   Aantal -> aantal                        Kostprijs -> kostprijs
#   Totale Kosten -> totale_kosten          Totale Omzet -> totale_omzet (x -1)
#   Eenheid -> eenheid                      Product Boekingsgroep -> product_boekingsgroep
#   Boekingssoort -> boekingssoort          Bewakingscode -> bewakingscode
#   Leveranciersnaam -> leveranciersnaam    Leverancier -> leverancier
#   Bedrijf -> bedrijf                      Hoofdproject -> hoofdproject
#   Projecttype -> projecttype              Productgroep -> productgroep
#   Artikelcategorie -> artikelcategorie    JobKey -> job_key
#   ItemKey -> item_key                     BudgetKey -> budget_key
#   DocumentKey -> document_key
#
# DAX-kolommen die nog moeten volgen (NIET in dit notebook):
#   - 'absoluut Aantal' = ABS(Aantal): vervalt (niet gebruikt in het rapport of in measures).
#   - Plaatser = LOOKUPVALUE(Resources[Resource Naam], Resources[No], Nummer): hier berekend (beslissing E2), zie onderaan.
#
# Verwacht van andere notebooks:
#   dim_subproject_map : key, hoofdproject, projecttype
#   dim_artikel        : nummer, productgroep, artikelcategorie   (TODO: 1 rij per nummer bevestigen)

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.cmfrtAPIJobLedgerEntries"
TARGET_TABLE = "lh_silver.silver.fct_projectpost"

# TODO: waarde controleren tegen de parameter Bedrijf (M: Bedrijf)
BEDRIJF = "Woodstoxx"

src = spark.read.table(SOURCE_TABLE)
sub = spark.read.table("lh_silver.silver.dim_subproject_map").select("key", "hoofdproject", "projecttype")
art = spark.read.table("lh_silver.silver.dim_artikel").select("nummer", "productgroep", "artikelcategorie")
# Plaatser: LOOKUPVALUE(Resources[Resource Naam], Resources[No], ProjectPosten[Nummer]).
#   Aannames: zoals LOOKUPVALUE op ALLE posten (ook artikelposten: valt een artikelnummer samen met een resourcenummer,
#   dan krijgt die post ook een plaatser, zoals in het origineel). Heeft hetzelfde resourcenummer meerdere namen, dan gaf
#   LOOKUPVALUE een fout (het model zet fouten om naar leeg) -> hier leeg. Runvolgorde: na nb_dim_resource.
plaatser = (spark.read.table("lh_silver.silver.dim_resource")
    .filter(F.col("no").isNotNull())
    .groupBy(F.col("no").alias("_res_no"))
    .agg(F.countDistinct("resource_naam").alias("_n"), F.first("resource_naam", ignorenulls=True).alias("_naam"))
    .select("_res_no", F.when(F.col("_n") == 1, F.col("_naam")).alias("plaatser")))

df = (
    src
    # M: Table.SelectColumns + Table.RenameColumns
    .select(
        F.col("jobNo").alias("projectnummer"),
        F.col("postingDate").cast("date").alias("boekingsdatum"),
        F.col("documentNo").alias("document_nr"),
        F.col("type").alias("type"),
        F.col("no").alias("nummer"),
        F.col("description").alias("omschrijving_1"),
        F.col("quantity").cast("double").alias("aantal"),
        F.col("unitCostLCY").cast("double").alias("kostprijs"),
        F.col("totalCostLCY").cast("double").alias("totale_kosten"),
        F.col("totalPriceLCY").cast("double").alias("totale_omzet"),
        F.col("unitOfMeasureCode").alias("eenheid"),
        F.col("entryType").alias("boekingssoort"),
        F.col("genProdPostingGroup").alias("product_boekingsgroep"),
        F.col("jobTaskNo").alias("bewakingscode"),
        F.col("description2").alias("omschrijving_2"),
        F.col("cmfrtJOSourceName").alias("leveranciersnaam"),
        F.col("cmfrtJOSourceNo").alias("leverancier"),
    )
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("job_key", F.concat_ws("-", "bedrijf", "projectnummer"))
    # M: Text.Combine({oms1, oms2}, " ") — Text.Combine slaat null over
    .withColumn("omschrijving", F.concat_ws(" ", "omschrijving_1", "omschrijving_2"))
    # M: NestedJoin Job - Subprojecten op JobKey (left outer) + expand Hoofdproject, Projecttype
    .join(sub, F.col("job_key") == sub["key"], "left")
    .drop("key")
    .withColumn("item_key", F.concat_ws("-", "bedrijf", "nummer"))
    # M: NestedJoin Items op ItemKey (left outer) + expand Productgroep, Artikelcategorie
    .join(art, "nummer", "left")
    # M: Totale Omzet * -1
    .withColumn("totale_omzet", F.col("totale_omzet") * F.lit(-1.0))
    .withColumn("budget_key", F.concat_ws("-", "bedrijf", "bewakingscode"))
    .withColumn("document_key", F.concat_ws("-", "bedrijf", "document_nr"))
    .join(plaatser, F.col("nummer") == F.col("_res_no"), "left").drop("_res_no")
)

COLUMNS = [
    "job_key", "budget_key", "bedrijf", "omschrijving", "hoofdproject", "projecttype", "productgroep",
    "artikelcategorie", "projectnummer", "boekingsdatum", "document_nr", "type", "nummer",
    "omschrijving_1", "aantal", "kostprijs", "totale_kosten", "totale_omzet", "eenheid", "boekingssoort",
    "product_boekingsgroep", "bewakingscode", "omschrijving_2", "leveranciersnaam", "leverancier",
    "item_key", "document_key", "plaatser",
]
df = df.select(*COLUMNS)

(df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle: joins mogen het aantal rijen niet wijzigen
out = spark.read.table(TARGET_TABLE)
print("bron:                 ", src.count())
print("fct_projectpost:      ", out.count())
print("zonder hoofdproject:  ", out.filter(F.col("hoofdproject").isNull()).count())
print("zonder productgroep:  ", out.filter(F.col("productgroep").isNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
