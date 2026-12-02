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

# Fabric notebook (PySpark): Bronze/Silver -> Silver voor 'Klantenposten' (incl. helper 'KLPosten-Detail').
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Klantenposten):
#   cmfrtAPICustLedgerEntries -> SelectColumns -> Bedrijf -> hernoemen -> DocumentKey = Bedrijf-Document Nummer
#   -> join Verkoopfacturen (LeftOuter) op DocumentKey = Key -> Betalingsconditie (paymentTermsCode), Project (cmfrtBAJobNo)
#   -> Betalingskey = Bedrijf-Betalingsconditie
#   -> join KLPosten-Detail (som amountLCY per custLedgerEntryNo) op Entry -> Resterend bedrag
#   -> KlantKey = Bedrijf-Klantnummer
# Bronnen: cmfrtAPICustLedgerEntries, cmfrtAPIDetailedCustLedgers (bronze) en verkoopfacturen (silver, nb_verkoopfacturen)
# Doel   : fct_klantenpost
#
# Mapping modelnaam -> deltakolom
#   Bedrijf -> bedrijf | Entry -> entry | Klantnummer -> klantnummer | Boekingsdatum -> boekingsdatum
#   Document Type -> document_type | Document Nummer -> document_nummer | Omschrijving -> omschrijving | Klant -> klant
#   Verkoopbedrag -> verkoopbedrag (salesLCY) | Klantgroep -> klantgroep (globalDimension1Code)
#   Productgroep -> productgroep (globalDimension2Code) | Verkoper -> verkoper | Gebruiker -> gebruiker (userID)
#   On Hold -> on_hold | Open -> open | Vervaldatum -> vervaldatum | Datum Afgesloten -> datum_afgesloten (closedAtDate)
#   Documentdatum -> documentdatum | Aanmaningsniveau -> aanmaningsniveau | Vooruitbetaling -> vooruitbetaling
#   Bericht aan ontvanger -> bericht_aan_ontvanger | Oorspronkelijk bedrag -> oorspronkelijk_bedrag (originalAmtLCY)
#   DocumentKey -> document_key | Betalingsconditie -> betalingsconditie | Project -> project
#   Betalingskey -> betalingskey | Resterend bedrag -> resterend_bedrag | KlantKey -> klant_key
#
# DAX-kolommen die nog moeten volgen (TODAY()-afhankelijk, dagelijks in gold/notebook berekenen of measure):
#   Vervallen, Leeftijd, betalingstermijn, Penaliteit Facturatie, Open/Afgesloten, Dagen tot penaliteit.
# Opmerking: 'Datum Afgesloten' = 1753-01-01 betekent open (zo gebruikt in de DAX-kolom Open/Afgesloten); niet omgezet.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.fct_klantenpost"

cle = spark.read.table("lh_bronze.bronze.cmfrtAPICustLedgerEntries")
detail = spark.read.table("lh_bronze.bronze.cmfrtAPIDetailedCustLedgers")
vf = spark.read.table("lh_silver.silver.verkoopfacturen").select(
    F.col("key").alias("vf_key"),
    F.col("payment_terms_code").alias("betalingsconditie"),
    F.col("cmfrt_ba_job_no").alias("project"),
)

# M helper KLPosten-Detail: Table.Group op custLedgerEntryNo met List.Sum([amountLCY])
kl_detail = (detail.groupBy("custLedgerEntryNo")
    .agg(F.sum(F.col("amountLCY").cast("double")).alias("resterend_bedrag"))
    .withColumnRenamed("custLedgerEntryNo", "kd_entry_no"))

basis = (cle.select(
        F.col("entryNo").cast("long").alias("entry"),
        F.col("customerNo").cast("string").alias("klantnummer"),
        F.col("postingDate").cast("timestamp").alias("boekingsdatum"),
        F.col("documentType").cast("string").alias("document_type"),
        F.col("documentNo").cast("string").alias("document_nummer"),
        F.col("description").cast("string").alias("omschrijving"),
        F.col("customerName").cast("string").alias("klant"),
        F.col("salesLCY").cast("double").alias("verkoopbedrag"),
        F.col("globalDimension1Code").cast("string").alias("klantgroep"),
        F.col("globalDimension2Code").cast("string").alias("productgroep"),
        F.col("salespersonCode").cast("string").alias("verkoper"),
        F.col("userID").cast("string").alias("gebruiker"),
        F.col("onHold").cast("string").alias("on_hold"),
        F.col("open").cast("boolean").alias("open"),
        F.col("dueDate").cast("timestamp").alias("vervaldatum"),
        F.col("closedAtDate").cast("timestamp").alias("datum_afgesloten"),
        F.col("documentDate").cast("timestamp").alias("documentdatum"),
        F.col("lastIssuedReminderLevel").cast("long").alias("aanmaningsniveau"),
        F.col("prepayment").cast("boolean").alias("vooruitbetaling"),
        F.col("messageToRecipient").cast("string").alias("bericht_aan_ontvanger"),
        F.col("originalAmtLCY").cast("double").alias("oorspronkelijk_bedrag"),
    )
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("document_key", F.concat_ws("-", F.col("bedrijf"), F.col("document_nummer"))))

silver = (basis
    # M: NestedJoin Verkoopfacturen (LeftOuter) op DocumentKey = Key
    .join(vf, F.col("document_key") == F.col("vf_key"), "left").drop("vf_key")
    .withColumn("betalingskey", F.concat_ws("-", F.col("bedrijf"), F.col("betalingsconditie")))
    # M: NestedJoin KLPosten-Detail (LeftOuter) op Entry = custLedgerEntryNo
    .join(kl_detail, F.col("entry") == F.col("kd_entry_no"), "left").drop("kd_entry_no")
    .withColumn("klant_key", F.concat_ws("-", F.col("bedrijf"), F.col("klantnummer")))
    .select(
        "bedrijf", "resterend_bedrag", "project", "betalingsconditie", "entry", "klantnummer", "boekingsdatum",
        "document_type", "document_nummer", "omschrijving", "klant", "verkoopbedrag", "klantgroep", "productgroep",
        "verkoper", "gebruiker", "on_hold", "open", "vervaldatum", "datum_afgesloten", "documentdatum",
        "aanmaningsniveau", "vooruitbetaling", "bericht_aan_ontvanger", "oorspronkelijk_bedrag", "document_key",
        "betalingskey", "klant_key",
    ))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle: de left joins mogen het aantal rijen niet wijzigen
print("bron cmfrtAPICustLedgerEntries:", cle.count())
print("silver:                     ", spark.read.table(TARGET_TABLE).count())
print("zonder betalingsconditie:   ", spark.read.table(TARGET_TABLE).filter(F.col("betalingsconditie").isNull()).count())
print("zonder resterend_bedrag:    ", spark.read.table(TARGET_TABLE).filter(F.col("resterend_bedrag").isNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
