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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Feestdagen' en 'Feestdagen verweerde kleuren'.
# Bron : xl_feestdagen (ruwe kopie van blad 'Feestdagen&verlof' uit Woodstoxx_levertermijnen_Afwerkingen_Parket_*.xlsm)
# Doel : feestdagen (een tabel; de M van beide modeltabellen verschilt enkel in de geselecteerde kolom)
#
# Mapping modelnaam -> deltakolom
#   Feestdagen[Feestdagen]                                  -> feestdagen.datum, soort = 'standaard'
#   'Feestdagen verweerde kleuren'[Feestdagen verweerde kleuren] -> feestdagen.datum, soort = 'verweerde_kleuren'
#
# DAX die hierop nog moet volgen: Productietermijn[Leverdatum] en [Leverdatum verweerde kleuren]
#   (filteren per soort). Het semantisch model heeft nu twee relaties naar de datumtabel; met een soort-kolom
#   wordt dat een gefilterde relatie of twee views/tabellen. Splitsen kan met een filter op soort.

from pyspark.sql import functions as F

SOURCE_TABLE = "lh_bronze.bronze.xl_feestdagen"  # geladen door dataflow df_excel
TARGET_TABLE = "lh_silver.silver.feestdagen"

# Kolommen van het blad na 'Headers met verhoogd niveau' (M: Table.PromoteHeaders), veronderstelt bronze met die kolomnamen
# De bronze-load (df_excel) promoveert de koprij al: kolommen Feestdagen en Feestdagen verweerde kleuren bestaan.
SOORTEN = {
    "Feestdagen": "standaard",
    "Feestdagen verweerde kleuren": "verweerde_kleuren",
}

# Bronze bewaart alles als tekst (datums als 'yyyy-MM-dd HH:mm:ss', foutcellen als foutcode zoals '#NAME?').
# try_cast geeft null bij een ongeldige waarde (ook met ANSI aan), zoals returnErrorValuesAsNull in het originele model.
EXCEL_FOUT = r"^#(NAME\?|VALUE!|REF!|DIV/0!|N/A|NUM!|NULL!|SPILL!|CALC!|GETTING_DATA)$"


def als_datum(kolom):
    return F.to_date(F.expr(f"try_cast(`{kolom}` as timestamp)"))


def als_geheel_getal(kolom):
    # M Int64.Type rondt af (half naar even); bround doet hetzelfde
    return F.bround(F.expr(f"try_cast(`{kolom}` as double)")).cast("long")


def toon_excel_fouten(df, kolommen):
    for k in kolommen:
        n = df.filter(F.col(f"`{k}`").rlike(EXCEL_FOUT)).count()
        if n:
            print(f"Excel-foutcellen in '{k}': {n} (worden null)")

src = spark.read.table(SOURCE_TABLE)
toon_excel_fouten(src, list(SOORTEN))

parts = []
for kolom, soort in SOORTEN.items():
    parts.append(
        src
        # M: Table.TransformColumnTypes(..., type date) + Table.SelectColumns({kolom})
        .select(als_datum(kolom).alias("datum"))
        # M: Table.SelectRows(each [kolom] <> null)
        .filter(F.col("datum").isNotNull())
        .withColumn("soort", F.lit(soort))
    )

silver = parts[0]
for p in parts[1:]:
    silver = silver.unionByName(p)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron:      ", src.count())
print("feestdagen:", spark.read.table(TARGET_TABLE).count())
spark.read.table(TARGET_TABLE).groupBy("soort").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
