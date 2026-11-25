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

# Fabric notebook (PySpark): Bronze/Silver -> Silver voor 'Vorderingsstaten'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Vorderingsstaten):
#   cmfrtAPIProgressStateVersions -> SelectColumns -> Bedrijf -> Key = Bedrijf-JobNo
#   -> Vorderingsstaat = PeriodEntryNo-VersionNo -> PSKey = JobNo-ProgressStateNo-PeriodEntryNo-VersionNo -> hernoemen
#   -> join Job - Subprojecten (LeftOuter) op Key -> IPL, Klant (-> Klantnaam), EPL, Hoofdproject
#   -> join Verkoopfacturen (2) (LeftOuter) op PSKey -> postingDate (-> Boekingsdatum)
# Bronnen: cmfrtAPIProgressStateVersions (bronze), dim_subproject_map en verkoopfacturen_2 (silver)
# Doel   : fct_vorderingsstaat
#
# Mapping modelnaam -> deltakolom
#   Vorderingsstaat -> vorderingsstaat | Bedrijf -> bedrijf | Key -> key | Klantnaam -> klantnaam (Klant uit subproject)
#   IPL -> ipl | EPL -> epl | Hoofdproject -> hoofdproject | Creatie datum -> creatie_datum (cmfrtMSCreationDate)
#   Project -> project (cmfrtMSJobNo) | Einde Periode -> einde_periode | Volgnummer -> volgnummer (PeriodEntryNo)
#   Start Periode -> start_periode | Nummer -> nummer (ProgressStateNo) | Status -> status | Versie -> versie
#   Bedrag -> bedrag | cmfrtMSCreditMemos -> cmfrt_ms_credit_memos | cmfrtMSInvoices -> cmfrt_ms_invoices
#   Project omschrijving -> project_omschrijving | Geboekte factuur -> geboekte_factuur (cmfrtMSPostedInvoices)
#   PSKey -> ps_key | Boekingsdatum -> boekingsdatum | Opmerkingen -> opmerkingen (cmfrtMSCustomField1)
#
# DAX-kolom Bewakingscode (constante "950", voor de relatie met Bewakingscodes): hier (beslissing E2).
# Leeftijd, Doorlooptijd, Penaliteit VS (TODAY()-afhankelijk): in gold (nb_gold_feiten).
# Klantnaam = kolom klant (billToName) uit dim_subproject_map; de controle op het bestaan van de kolom blijft als vangnet.
# TODO: Text.From(getal, "nl-BE") wordt cast(long).cast(string); controleren dat de nummers in bronze gehele getallen zijn.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.fct_vorderingsstaat"

ps = spark.read.table("lh_bronze.bronze.cmfrtAPIProgressStateVersions")
sub_src = spark.read.table("lh_silver.silver.dim_subproject_map")
vf2 = spark.read.table("lh_silver.silver.verkoopfacturen_2").select(
    F.col("ps_key").alias("vf_ps_key"),
    F.col("posting_date").alias("boekingsdatum"),
)

klant_expr = F.col("klant").cast("string") if "klant" in sub_src.columns else F.lit(None).cast("string")
sub = sub_src.select(
    F.col("key").alias("sp_key"),
    F.col("ipl").alias("ipl"),
    klant_expr.alias("klantnaam"),
    F.col("epl").alias("epl"),
    F.col("hoofdproject").alias("hoofdproject"),
)


def getal_tekst(c):
    return F.col(c).cast("long").cast("string")


basis = (ps.select(
        F.col("cmfrtMSCreationDate").cast("timestamp").alias("creatie_datum"),
        F.col("cmfrtMSCustomField1").cast("string").alias("opmerkingen"),
        F.col("cmfrtMSJobNo").cast("string").alias("project"),
        F.col("cmfrtMSPeriodEnd").cast("timestamp").alias("einde_periode"),
        F.col("cmfrtMSPeriodEntryNo").cast("long").alias("volgnummer"),
        F.col("cmfrtMSPeriodStart").cast("timestamp").alias("start_periode"),
        F.col("cmfrtMSProgressStateNo").cast("long").alias("nummer"),
        F.col("cmfrtMSStatus").cast("string").alias("status"),
        F.col("cmfrtMSVersionNo").cast("long").alias("versie"),
        F.col("cmfrtMSAmount").cast("double").alias("bedrag"),
        F.col("cmfrtMSCreditMemos").cast("long").alias("cmfrt_ms_credit_memos"),
        F.col("cmfrtMSInvoices").cast("long").alias("cmfrt_ms_invoices"),
        F.col("cmfrtMSJobDescription").cast("string").alias("project_omschrijving"),
        F.col("cmfrtMSPostedInvoices").cast("long").alias("geboekte_factuur"),
    )
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("key", F.concat_ws("-", F.col("bedrijf"), F.col("project")))
    .withColumn("vorderingsstaat", F.concat_ws("-", getal_tekst("volgnummer"), getal_tekst("versie")))
    .withColumn("ps_key", F.concat_ws("-", F.col("project"), getal_tekst("nummer"),
                                      getal_tekst("volgnummer"), getal_tekst("versie"))))

silver = (basis
    # M: NestedJoin Job - Subprojecten (LeftOuter) op Key
    .join(sub, F.col("key") == F.col("sp_key"), "left").drop("sp_key")
    # M: NestedJoin Verkoopfacturen (2) (LeftOuter) op PSKey
    .join(vf2, F.col("ps_key") == F.col("vf_ps_key"), "left").drop("vf_ps_key")
    # DAX Bewakingscode = "950" (constante: vorderingsstaten horen bij de bewakingscode omzet)
    .withColumn("bewakingscode", F.lit("950"))
    .select(
        "vorderingsstaat", "bedrijf", "key", "klantnaam", "ipl", "epl", "hoofdproject", "creatie_datum", "project",
        "einde_periode", "volgnummer", "start_periode", "nummer", "status", "versie", "bedrag",
        "cmfrt_ms_credit_memos", "cmfrt_ms_invoices", "project_omschrijving", "geboekte_factuur", "ps_key",
        "boekingsdatum", "opmerkingen", "bewakingscode",
    ))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle: de left joins mogen het aantal rijen niet wijzigen
print("bron cmfrtAPIProgressStateVersions:", ps.count())
print("silver:                         ", spark.read.table(TARGET_TABLE).count())
print("zonder hoofdproject:            ", spark.read.table(TARGET_TABLE).filter(F.col("hoofdproject").isNull()).count())
print("zonder boekingsdatum:           ", spark.read.table(TARGET_TABLE).filter(F.col("boekingsdatum").isNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
