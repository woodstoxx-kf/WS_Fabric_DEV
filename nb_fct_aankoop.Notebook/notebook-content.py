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

# Fabric notebook (PySpark): Bronze -> Silver voor 'AankoopPosten' (incl. helper 'Purch-Regels').
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel:
#   Purch-Regels : cmfrtAPIPurchaseLines -> SelectColumns -> Bedrijf, Key (Bedrijf-documentNo), JobKey, BudgetKey -> hernoemen
#   AankoopPosten: cmfrtAPIPurchaseHeaders -> SelectColumns -> Bedrijf, Key -> hernoemen -> Creatiedatum als date
#                  -> join Purch-Regels (LeftOuter) op Key -> filter Document Type = "Order"
#                  -> Middellijst = Project-Middellijst Regelnr
# Bronnen: cmfrtAPIPurchaseHeaders, cmfrtAPIPurchaseLines (bronze)
# Doel   : fct_aankoop
#
# Mapping modelnaam -> deltakolom
#  Header: Leveranciersnr -> leveranciersnr | DocNr -> docnr (no) | Referentie -> referentie (yourReference)
#   Boekingsdatum -> boekingsdatum | Verwachte ontvangstdatum -> verwachte_ontvangstdatum
#   Betalingsconditie -> betalingsconditie | Laatste ontvangst -> laatste_ontvangst (lastReceivingNo)
#   Leverancier -> leverancier | Document Datum -> document_datum | Toegezegde ontvangstdatum -> toegezegde_ontvangstdatum
#   Document Bedrag -> document_bedrag | Meerwerk -> meerwerk (CustomField1) | VO Regel -> vo_regel (CustomField3)
#   Project Ref -> project_ref (CustomField4) | Creatiedatum -> creatiedatum | Creatie door -> creatie_door
#   Bedrijf -> bedrijf | Key -> key
#  Regels: Bedrag -> bedrag | Verkoopdocument -> verkoopdocument | Identifier 1/2 -> identifier_1/identifier_2
#   Volledig ontvangen -> volledig_ontvangen | Omschrijving 1/2 -> omschrijving_1/omschrijving_2 | Kostprijs -> kostprijs
#   Document NR -> document_nr | Document Type -> document_type | Eenheid -> eenheid | Project -> project
#   Middellijst Regelnr -> middellijst_regelnr | Bewakingscode -> bewakingscode | Regel -> regel | Vestiging -> vestiging
#   Nummer -> nummer | Openstaand Bedrag -> openstaand_bedrag | Openstaand Aantal -> openstaand_aantal
#   Aantal Gefactureerd -> aantal_gefactureerd | Aantal Ontvangen niet Gefactureerd -> aantal_ontvangen_niet_gefactureerd
#   Aantal Ontvangen -> aantal_ontvangen | Aantal Te Factureren -> aantal_te_factureren
#   Aantal te ontvangen -> aantal_te_ontvangen | Aantal -> aantal | Bedrijf.1 -> bedrijf_1 (bedrijf van de regel)
#   JobKey -> job_key | BudgetKey -> budget_key | Middellijst -> middellijst
#
# DAX-kolommen 'Openstaand Bedrag2' en 'Nog te factureren': hier berekend (beslissing E2, 25/11/2026: rijlogica zonder
#   TODAY() in silver). BLANK-rekenen zoals DAX: een leeg aantal of lege kostprijs geeft een leeg resultaat.
# De helper Purch-Regels is hier een tussenstap, geen aparte silver-tabel.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.fct_aankoop"

hdr = spark.read.table("lh_bronze.bronze.cmfrtAPIPurchaseHeaders")
lines = spark.read.table("lh_bronze.bronze.cmfrtAPIPurchaseLines")

# Helper Purch-Regels: kolommen kiezen/hernoemen + Key, JobKey, BudgetKey ("-" als scheidingsteken)
regels = (lines.select(
        F.col("amount").cast("double").alias("bedrag"),
        F.col("cmfrtBACustomField1").cast("string").alias("verkoopdocument"),
        F.col("cmfrtJOID1").cast("string").alias("identifier_1"),
        F.col("cmfrtJOID2").cast("string").alias("identifier_2"),
        F.col("completelyReceived").cast("boolean").alias("volledig_ontvangen"),
        F.col("description").cast("string").alias("omschrijving_1"),
        F.col("description2").cast("string").alias("omschrijving_2"),
        F.col("directUnitCost").cast("double").alias("kostprijs"),
        F.col("documentNo").cast("string").alias("document_nr"),
        F.col("documentType").cast("string").alias("document_type"),
        F.col("itemReferenceUnitOfMeasure").cast("string").alias("eenheid"),
        F.col("jobNo").cast("string").alias("project"),
        F.col("jobPlanningLineNo").cast("long").alias("middellijst_regelnr"),
        F.col("jobTaskNo").cast("string").alias("bewakingscode"),
        F.col("lineNo").cast("long").alias("regel"),
        F.col("locationCode").cast("string").alias("vestiging"),
        F.col("no").cast("string").alias("nummer"),
        F.col("outstandingAmountLCY").cast("double").alias("openstaand_bedrag"),
        F.col("outstandingQtyBase").cast("double").alias("openstaand_aantal"),
        F.col("qtyInvoicedBase").cast("double").alias("aantal_gefactureerd"),
        F.col("qtyRcdNotInvoicedBase").cast("double").alias("aantal_ontvangen_niet_gefactureerd"),
        F.col("qtyReceivedBase").cast("double").alias("aantal_ontvangen"),
        F.col("qtyToInvoiceBase").cast("double").alias("aantal_te_factureren"),
        F.col("qtyToReceiveBase").cast("double").alias("aantal_te_ontvangen"),
        F.col("quantity").cast("double").alias("aantal"),
    )
    .withColumn("bedrijf_1", F.lit(BEDRIJF))
    .withColumn("regel_key", F.concat_ws("-", F.col("bedrijf_1"), F.col("document_nr")))
    .withColumn("job_key", F.concat_ws("-", F.col("bedrijf_1"), F.col("project")))
    .withColumn("budget_key", F.concat_ws("-", F.col("bedrijf_1"), F.col("bewakingscode"))))

# AankoopPosten (hoofd): kolommen kiezen/hernoemen, Bedrijf, Key
koppen = (hdr.select(
        F.col("buyFromVendorNo").cast("string").alias("leveranciersnr"),
        F.col("no").cast("string").alias("docnr"),
        F.col("yourReference").cast("string").alias("referentie"),
        F.col("postingDate").cast("timestamp").alias("boekingsdatum"),
        F.col("expectedReceiptDate").cast("timestamp").alias("verwachte_ontvangstdatum"),
        F.col("paymentTermsCode").cast("string").alias("betalingsconditie"),
        F.col("lastReceivingNo").cast("string").alias("laatste_ontvangst"),
        F.col("buyFromVendorName").cast("string").alias("leverancier"),
        F.col("documentDate").cast("timestamp").alias("document_datum"),
        F.col("promisedReceiptDate").cast("timestamp").alias("toegezegde_ontvangstdatum"),
        F.col("cmfrtFIAmountExclusiveVAT").cast("double").alias("document_bedrag"),
        F.col("cmfrtBACustomField1").cast("string").alias("meerwerk"),
        F.col("cmfrtBACustomField3").cast("string").alias("vo_regel"),
        F.col("cmfrtBACustomField4").cast("string").alias("project_ref"),
        F.col("systemCreatedAt").cast("date").alias("creatiedatum"),      # M: type date
        F.col("systemCreatedBy").cast("string").alias("creatie_door"),
    )
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("key", F.concat_ws("-", F.col("bedrijf"), F.col("docnr"))))

silver = (koppen
    # M: NestedJoin Purch-Regels (LeftOuter) op Key; een kop met n regels geeft n rijen
    .join(regels, koppen["key"] == regels["regel_key"], "left").drop("regel_key")
    # M: Table.SelectRows(each [Document Type] = "Order"); koppen zonder regel (null) vallen hier weg
    .filter(F.col("document_type") == "Order")
    # M: Middellijst = Project & "-" & Text.From(Middellijst Regelnr); nulls worden overgeslagen zoals in Text.Combine
    .withColumn("middellijst", F.concat_ws("-", F.col("project"), F.col("middellijst_regelnr").cast("string")))
    # DAX 'Openstaand Bedrag2' = IF(Aantal - Aantal Ontvangen < 0, 0, (Aantal - Aantal Ontvangen) x Kostprijs)
    .withColumn("openstaand_bedrag2",
        F.when((F.col("aantal") - F.col("aantal_ontvangen")) < 0, F.lit(0.0))
         .otherwise((F.col("aantal") - F.col("aantal_ontvangen")) * F.col("kostprijs")))
    # DAX 'Nog te factureren' = IF(Aantal - Aantal Gefactureerd > 0, (Aantal - Aantal Gefactureerd) x Kostprijs, 0)
    #   (gold dim_project rekent dit voor 'Voortgang % - Plaatsing' nog zelf uit fct_aankoop; zelfde formule)
    .withColumn("nog_te_factureren",
        F.when((F.col("aantal") - F.col("aantal_gefactureerd")) > 0,
               (F.col("aantal") - F.col("aantal_gefactureerd")) * F.col("kostprijs"))
         .otherwise(F.lit(0.0)))
    .select(
        "job_key", "budget_key", "middellijst", "bedrijf", "key", "document_type", "project", "bewakingscode",
        "nummer", "aantal", "eenheid", "kostprijs", "bedrag", "openstaand_bedrag", "aantal_ontvangen",
        "aantal_ontvangen_niet_gefactureerd", "aantal_gefactureerd", "aantal_te_factureren", "openstaand_aantal",
        "middellijst_regelnr", "verkoopdocument", "volledig_ontvangen", "vestiging", "identifier_1", "identifier_2",
        "regel", "leveranciersnr", "docnr", "referentie", "boekingsdatum", "verwachte_ontvangstdatum",
        "betalingsconditie", "laatste_ontvangst", "leverancier", "document_datum", "toegezegde_ontvangstdatum",
        "document_bedrag", "meerwerk", "vo_regel", "project_ref", "creatiedatum", "creatie_door", "omschrijving_1",
        "omschrijving_2", "document_nr", "aantal_te_ontvangen", "bedrijf_1",
        "openstaand_bedrag2", "nog_te_factureren",
    ))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron koppen:              ", hdr.count())
print("bron regels:              ", lines.count())
print("regels met documentType=Order:", regels.filter(F.col("document_type") == "Order").count())
print("silver:                   ", spark.read.table(TARGET_TABLE).count())
print("regels zonder kop:        ", regels.join(koppen, regels["regel_key"] == koppen["key"], "left_anti").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
