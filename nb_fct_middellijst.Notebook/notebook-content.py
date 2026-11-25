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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Middellijst'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Middellijst).
# Bron  : cmfrtWDSJobPlanningLines (cmfrtWDSJobPlanningLines, kolomnamen zoals de BC-API),
#         dim_subproject_map (Job - Subprojecten), dim_artikel (Artikelen)
# Doel  : Silver-tabel fct_middellijst
#
# Mapping modelnaam -> deltakolom
#   Project -> project                         Regel -> regel
#   Mijlpaaldatum -> mijlpaaldatum             Document Nr -> document_nr
#   Type -> type                               Nummer -> nummer
#   Omschrijving -> omschrijving               Omschrijving 2 -> omschrijving_2
#   Aantal -> aantal                           Kostprijs -> kostprijs
#   Totale Kost -> totale_kost                 Eenheidsprijs -> eenheidsprijs
#   Totale verkoopprijs -> totale_verkoopprijs Eenheid -> eenheid
#   Vestiging -> vestiging                     Bewakingscode -> bewakingscode
#   Regelsoort -> regelsoort                   Status Project -> status_project
#   Te verwerken aantal -> te_verwerken_aantal
#   Te verwerken aantal (Basis) -> te_verwerken_aantal_basis
#   Aantal Verwerkt -> aantal_verwerkt         Aantal (Basis) -> aantal_basis
#   Identifier 1 -> identifier_1               Identifier 2 -> identifier_2
#   Leverancier -> leverancier                 Type Verwerking -> type_verwerking
#   Status -> status                           Meetstaatcode -> meetstaatcode
#   Meetstaatlijn -> meetstaatlijn             Uitvoerder -> uitvoerder
#   Datum Goedgekeurd -> datum_goedgekeurd     Creatie -> creatie
#   Projectomschrijving -> projectomschrijving Creatiedatum -> creatiedatum
#   Begindatum -> begindatum                   Hoofdproject -> hoofdproject
#   Deelproject -> deelproject                 Projecttype -> projecttype
#   Extra Status -> extra_status               Productgroep -> productgroep
#   Artikelcategorie -> artikelcategorie
#
# DAX-kolommen die nog moeten volgen (NIET in dit notebook):
#   - 'Nog te verwerken' = Aantal - 'Aantal verwerkt'
#   - 'Nog te verwerken kost - CA' (afhankelijk van Nog te verwerken, Extra Status, Status, Productgroep, Kostprijs)
#
# Verwacht van andere notebooks:
#   dim_subproject_map : key, projectomschrijving, creatiedatum, begindatum, hoofdproject, deelproject,
#                        projecttype, extra_status   (TODO: bevestig projectomschrijving/creatiedatum/begindatum)
#   dim_artikel        : nummer, productgroep, artikelcategorie   (TODO: bevestig kolom nummer; 1 rij per nummer)

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.cmfrtWDSJobPlanningLines"
TARGET_TABLE = "lh_silver.silver.fct_middellijst"

# De M-join op Job - Subprojecten gebeurt op Project (zonder bedrijf); dim_subproject_map heeft key = bedrijf-project.
# TODO: waarde controleren tegen de parameter Bedrijf; enkel relevant voor het opbouwen van de key.
BEDRIJF = "Woodstoxx"

src = spark.read.table(SOURCE_TABLE)
sub = spark.read.table("lh_silver.silver.dim_subproject_map").select(
    "key", "projectomschrijving", "creatiedatum", "begindatum", "hoofdproject", "deelproject",
    "projecttype", "extra_status",
)
art = spark.read.table("lh_silver.silver.dim_artikel").select("nummer", "productgroep", "artikelcategorie")

df = (
    src
    # M: Table.SelectColumns + Table.TransformColumnTypes (systemCreatedAt -> date) + Table.RenameColumns
    .select(
        F.col("jobNo").alias("project"),
        F.col("lineNo").cast("long").alias("regel"),
        F.col("planningDate").cast("date").alias("mijlpaaldatum"),
        F.col("type").alias("type"),
        F.col("no").alias("nummer"),
        F.col("description").alias("omschrijving"),
        F.col("quantity").cast("double").alias("aantal"),
        F.col("unitCostLCY").cast("double").alias("kostprijs"),
        F.col("totalCostLCY").cast("double").alias("totale_kost"),
        F.col("unitPriceLCY").cast("double").alias("eenheidsprijs"),
        F.col("totalPriceLCY").cast("double").alias("totale_verkoopprijs"),
        F.col("unitOfMeasureCode").alias("eenheid"),
        F.col("locationCode").alias("vestiging"),
        F.col("jobTaskNo").alias("bewakingscode"),
        F.col("description2").alias("omschrijving_2"),
        F.col("status").alias("status_project"),
        F.col("lineType").alias("regelsoort"),
        F.col("remainingQty").cast("double").alias("te_verwerken_aantal"),
        F.col("remainingQtyBase").cast("double").alias("te_verwerken_aantal_basis"),
        F.col("qtyPosted").cast("double").alias("aantal_verwerkt"),
        F.col("quantityBase").cast("double").alias("aantal_basis"),
        F.col("cmfrtJOID1").alias("identifier_1"),
        F.col("cmfrtJOID2").alias("identifier_2"),
        F.col("cmfrtJOVendorNo").alias("leverancier"),
        F.col("cmfrtJOHandleType").alias("type_verwerking"),
        F.col("cmfrtJOStatus").alias("status"),
        F.col("cmfrtMSMeasureStateID").alias("meetstaatcode"),
        F.col("cmfrtMSMeasureStatLineNo").cast("long").alias("meetstaatlijn"),
        F.col("cmfrtBACustomField3").alias("uitvoerder"),
        F.col("documentNo").alias("document_nr"),
        F.col("cmfrtWDSApprovedDate").cast("date").alias("datum_goedgekeurd"),
        F.col("systemCreatedAt").cast("date").alias("creatie"),
    )
    # M: Table.SelectRows(each [Type] = "Item")
    .filter(F.col("type") == "Item")
    # M: NestedJoin Job - Subprojecten op Project (left outer) + expand 7 kolommen
    .withColumn("_key", F.concat_ws("-", F.lit(BEDRIJF), F.col("project")))
    .join(sub, F.col("_key") == sub["key"], "left")
    .drop("_key", "key")
    # M: NestedJoin Artikelen op Nummer (left outer) + expand Productgroep, Artikelcategorie
    .join(art, "nummer", "left")
    # DAX 'Nog te verwerken' = Aantal - Aantal verwerkt (E2: rijlogica in silver). BLANK telt als 0, beide leeg -> leeg.
    .withColumn("nog_te_verwerken",
        F.when(F.col("aantal").isNull() & F.col("aantal_verwerkt").isNull(), F.lit(None).cast("double"))
         .otherwise(F.coalesce(F.col("aantal"), F.lit(0.0)) - F.coalesce(F.col("aantal_verwerkt"), F.lit(0.0))))
    # DAX 'Nog te verwerken kost - CA' = Kostprijs x Nog te verwerken ALS Nog te verwerken > 1 (zo in het origineel: > 1,
    #   niet > 0) EN Extra status = "9-COMM. AFGESLOTEN" EN Status = "Approved" EN Productgroep niet Toebehoren/DIVERS/KIT;
    #   anders 0. Vergelijkingen hoofdletterongevoelig zoals DAX; lege productgroep telt als 'niet uitgesloten' (BLANK <> x).
    .withColumn("nog_te_verwerken_kost_ca",
        F.when((F.col("nog_te_verwerken") > 1)
               & (F.upper(F.coalesce(F.col("extra_status"), F.lit(""))) == "9-COMM. AFGESLOTEN")
               & (F.upper(F.coalesce(F.col("status"), F.lit(""))) == "APPROVED")
               & ~F.upper(F.coalesce(F.col("productgroep"), F.lit(""))).isin("TOEBEHOREN", "DIVERS", "KIT"),
               F.col("kostprijs") * F.col("nog_te_verwerken"))
         .otherwise(F.lit(0.0)))
)

COLUMNS = [
    "creatiedatum", "projecttype", "deelproject", "hoofdproject", "extra_status", "projectomschrijving",
    "begindatum", "regel", "project", "mijlpaaldatum", "document_nr", "type", "nummer", "omschrijving",
    "aantal", "kostprijs", "totale_kost", "eenheidsprijs", "totale_verkoopprijs", "eenheid", "vestiging",
    "bewakingscode", "regelsoort", "omschrijving_2", "status_project", "te_verwerken_aantal",
    "te_verwerken_aantal_basis", "aantal_verwerkt", "aantal_basis", "identifier_1", "identifier_2",
    "leverancier", "type_verwerking", "status", "meetstaatcode", "meetstaatlijn", "uitvoerder",
    "productgroep", "artikelcategorie", "datum_goedgekeurd", "creatie",
    "nog_te_verwerken", "nog_te_verwerken_kost_ca",
]
df = df.select(*COLUMNS)

(df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle: joins mogen het aantal rijen niet wijzigen
n_item = src.filter(F.col("type") == "Item").count()
out = spark.read.table(TARGET_TABLE)
print("bron (alle rijen):    ", src.count())
print("bron (Type = Item):   ", n_item)
print("fct_middellijst:      ", out.count())
print("zonder hoofdproject:  ", out.filter(F.col("hoofdproject").isNull()).count())
print("zonder productgroep:  ", out.filter(F.col("productgroep").isNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
