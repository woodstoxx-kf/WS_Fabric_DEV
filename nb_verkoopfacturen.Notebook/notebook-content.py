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

# Fabric notebook (PySpark): Bronze -> Silver voor de helpers 'Verkoopfacturen' en 'Verkoopfacturen (2)'.
# Eenmalig berekend; gelezen door nb_fct_klantenpost (verkoopfacturen) en nb_fct_vorderingsstaat (verkoopfacturen_2).
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel:
#   Table.Combine({cmfrtAPISalesCrMemoHeaders, cmfrtAPISalesInvoiceHeaders}) -> SelectColumns -> Bedrijf
#   -> Key = Bedrijf-no -> Table.Distinct op Key -> PSKey = Job-ProgressState-PeriodEntry-Version
#   Alleen 'Verkoopfacturen (2)': postingDate i.p.v. paymentTermsCode, daarna filter PSKey <> "" en Table.Distinct op PSKey.
# Bronnen: cmfrtAPISalesCrMemoHeaders, cmfrtAPISalesInvoiceHeaders (bronze)
# Doel   : verkoopfacturen en verkoopfacturen_2
#
# Mapping modelnaam -> deltakolom (zelfde namen in beide tabellen)
#   no -> no | paymentTermsCode -> payment_terms_code (enkel verkoopfacturen) | postingDate -> posting_date (enkel _2)
#   cmfrtBAJobNo -> cmfrt_ba_job_no | cmfrtMSProgressStateNo -> cmfrt_ms_progress_state_no
#   cmfrtMSPeriodEntryNo -> cmfrt_ms_period_entry_no | cmfrtMSVersionNo -> cmfrt_ms_version_no
#   Bedrijf -> bedrijf | Key -> key | PSKey -> ps_key
#
# DAX-kolommen: geen (helpers).
# TODO: M kiest bij dubbele Key/PSKey de eerste rij van de gecombineerde tabel (eerst creditnota's, dan facturen,
#       daarna bronvolgorde). Spark heeft geen bronvolgorde: hier bron (creditnota eerst) en daarna 'no'.
# TODO: Text.From(getal, "nl-BE") wordt hier cast(long).cast(string); controleren dat de nummers in bronze gehele getallen zijn.

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BEDRIJF = "Woodstoxx"
TARGET_VF = "lh_silver.silver.verkoopfacturen"
TARGET_VF2 = "lh_silver.silver.verkoopfacturen_2"

cr = spark.read.table("lh_bronze.bronze.cmfrtAPISalesCrMemoHeaders")
inv = spark.read.table("lh_bronze.bronze.cmfrtAPISalesInvoiceHeaders")


def getal_tekst(c):
    return F.col(c).cast("long").cast("string")


def combineer(extra_bron, extra_doel, extra_type):
    # M: Table.Combine (creditnota's eerst) + SelectColumns
    def kies(df, volgorde):
        # M: Table.Combine vult kolommen die in één van beide tabellen ontbreken aan met null;
        # SelectColumns gebeurt pas daarna. Hier: ontbrekende kolom -> null (getypeerd).
        def kol(naam, dtype):
            return (F.col(naam) if naam in df.columns else F.lit(None)).cast(dtype)
        return df.select(
            kol("no", "string").alias("no"),
            kol(extra_bron, extra_type).alias(extra_doel),
            kol("cmfrtBAJobNo", "string").alias("cmfrt_ba_job_no"),
            kol("cmfrtMSProgressStateNo", "long").alias("cmfrt_ms_progress_state_no"),
            kol("cmfrtMSPeriodEntryNo", "long").alias("cmfrt_ms_period_entry_no"),
            kol("cmfrtMSVersionNo", "long").alias("cmfrt_ms_version_no"),
            F.lit(volgorde).alias("bron_volgorde"),
        )
    return (kies(cr, 0).unionByName(kies(inv, 1))
        .withColumn("bedrijf", F.lit(BEDRIJF))
        .withColumn("key", F.concat_ws("-", F.col("bedrijf"), F.col("no"))))


def eerste_per(df, kolom):
    # M: Table.Distinct(..., {kolom}) = eerste rij behouden
    w = Window.partitionBy(kolom).orderBy("bron_volgorde", "no")
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def met_pskey(df):
    # M: Text.Combine({Text.From(JobNo), Text.From(ProgressStateNo), Text.From(PeriodEntryNo), Text.From(VersionNo)}, "-");
    # nulls worden net als in Text.Combine overgeslagen (concat_ws).
    return df.withColumn("ps_key", F.concat_ws(
        "-", F.col("cmfrt_ba_job_no"), getal_tekst("cmfrt_ms_progress_state_no"),
        getal_tekst("cmfrt_ms_period_entry_no"), getal_tekst("cmfrt_ms_version_no")))


kolommen = ["no", "{extra}", "cmfrt_ba_job_no", "cmfrt_ms_progress_state_no", "cmfrt_ms_period_entry_no",
            "cmfrt_ms_version_no", "bedrijf", "key", "ps_key"]

# Verkoopfacturen: paymentTermsCode
vf = met_pskey(eerste_per(combineer("paymentTermsCode", "payment_terms_code", "string"), "key"))
vf = vf.select(*[c.format(extra="payment_terms_code") for c in kolommen])

# Verkoopfacturen (2): postingDate, extra filter PSKey <> "" en distinct op PSKey
vf2_basis = met_pskey(eerste_per(combineer("postingDate", "posting_date", "timestamp"), "key"))
vf2 = (eerste_per(vf2_basis.filter(F.col("ps_key") != ""), "ps_key")
    .select(*[c.format(extra="posting_date") for c in kolommen]))

for df, naam in ((vf, TARGET_VF), (vf2, TARGET_VF2)):
    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(naam))

for naam, df in (("creditnota's", cr), ("facturen", inv)):
    ontbreekt = [c for c in ("cmfrtBAJobNo", "cmfrtMSProgressStateNo", "cmfrtMSPeriodEntryNo", "cmfrtMSVersionNo") if c not in df.columns]
    if ontbreekt:
        print(f"Kolommen niet aanwezig in {naam} (leeg ingevuld, zoals Table.Combine): {ontbreekt}")
print("bron creditnota's:        ", cr.count())
print("bron facturen:            ", inv.count())
print(TARGET_VF + ":", spark.read.table(TARGET_VF).count())
print(TARGET_VF2 + ":", spark.read.table(TARGET_VF2).count())
print("dubbele key (vf):         ", vf.groupBy("key").count().filter("count > 1").count(), "(moet 0 zijn)")
print("dubbele ps_key (vf2):     ", vf2.groupBy("ps_key").count().filter("count > 1").count(), "(moet 0 zijn)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
