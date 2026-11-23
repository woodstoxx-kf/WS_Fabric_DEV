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

# Fabric notebook (PySpark): statische lijsten ('Enter data' / Table.FromRows) -> Silver.
# Doel : pagina_beveiliging, projectie_v2_index
#
# Mapping modelnaam -> deltakolom
#   Pagina Beveiliging: Pagina -> pagina, Tonen -> tonen
#   Projectie v2     : Index -> index, Jaar -> jaar, Maandnr -> maandnr, Maand -> maand
#
# DAX-kolommen die nog moeten volgen (Projectie v2): Projectie, Gepresteerd (leunen op ProjectenNAV / Kalender),
#   Link (= jaar & "-" & maandnr).
# Marge (GENERATESERIES 0-1) en Measures 1 vallen buiten dit notebook.

from pyspark.sql import functions as F

# M: Table.FromRows(...) met Table.TransformColumnTypes (text, text)
pagina_beveiliging = spark.createDataFrame(
    [
        ("Totaal Projectleider", "Ja"),
        ("Overzicht Bonus BUM", "Ja"),
    ],
    schema="pagina string, tonen string",
)

# M: Table.FromRows(...) met Table.TransformColumnTypes (Index/Jaar/Maandnr Int64, Maand text)
# De 72 rijen uit de M (index 1..72 = jan 2021 .. dec 2026) worden volledig opgebouwd uit dezelfde reeks.
MAANDEN = ["Januari", "Februari", "Maart", "April", "Mei", "Juni", "Juli",
           "Augustus", "September", "Oktober", "November", "December"]
rows = [
    (12 * (jaar - 2021) + m, jaar, m, MAANDEN[m - 1])
    for jaar in range(2021, 2027)
    for m in range(1, 13)
]
projectie_v2_index = spark.createDataFrame(
    rows,
    schema="index long, jaar long, maandnr long, maand string",
)

for naam, df in [("lh_silver.silver.pagina_beveiliging", pagina_beveiliging), ("lh_silver.silver.projectie_v2_index", projectie_v2_index)]:
    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(naam))
    print(naam, spark.read.table(naam).count())  # verwacht 2 en 72

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
