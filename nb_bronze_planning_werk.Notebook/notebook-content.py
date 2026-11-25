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

# Fabric notebook (PySpark): bron -> Bronze voor de Visual Planning Excel-export ('Planning Werk').
# Waarom een notebook i.p.v. de dataflow: Visual Planning stuurt een .xlsx met het content-type van het oude
# .xls-formaat; Excel.Workbook in Fabric koos daardoor (niet altijd, maar wel regelmatig) de ACE-provider, die
# Fabric niet heeft. pandas/openpyxl lezen het .xlsx-bestand rechtstreeks.
# Doel : lh_bronze.bronze.vp_planning_werk  (zelfde vorm als voorheen uit df_visual_planning)
#   - eerste blad van de export, koprij = kolomnamen
#   - alles als tekst: datums 'yyyy-MM-dd HH:mm:ss', getallen zonder overbodige '.0', ja/nee 'true'/'false',
#     Excel-foutcellen als foutcode (bv. '#NAME?')
# De export-URL bevat de toegangscode van Visual Planning (keuze B: bewust in de code, geen Key Vault).

import io
import math
from datetime import date, datetime, time

import pandas as pd
import requests
from pyspark.sql import types as T

EXPORT_URL = "https://fr02.visual-planning.com/woodstock/eventexport.do?PLANNING=WOODSTOXX_V0&EXPORT=4369-ADC5-6B4C-D95C-A1E7-9CAA-AFBC-032E"
TARGET_TABLE = "lh_bronze.bronze.vp_planning_werk"

antwoord = requests.get(EXPORT_URL, timeout=300)
antwoord.raise_for_status()
inhoud = antwoord.content
if not inhoud.startswith(b"PK"):
    raise ValueError(
        f"Export is geen .xlsx-bestand (content-type '{antwoord.headers.get('Content-Type')}', "
        f"begint met {inhoud[:20]!r}). Controleer de export in Visual Planning.")

# Eerste blad, koprij als kolomnamen, waarden zoals in de cellen (geen type-inferentie door pandas)
pdf = pd.read_excel(io.BytesIO(inhoud), sheet_name=0, header=0, dtype=object, engine="openpyxl")


def als_tekst(v):
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if v is pd.NaT:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (pd.Timestamp, datetime)):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, date):
        return v.strftime("%Y-%m-%d")
    if isinstance(v, time):
        return v.strftime("%H:%M:%S")
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return format(v, ".15g")
    return str(v)


kolommen = [str(c) for c in pdf.columns]
rijen = [tuple(als_tekst(v) for v in rij) for rij in pdf.itertuples(index=False, name=None)]
schema = T.StructType([T.StructField(c, T.StringType(), True) for c in kolommen])
bronze = spark.createDataFrame(rijen, schema)

(bronze.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    # kolomnamen met spaties ('Start date') vereisen Delta column mapping
    .option("delta.columnMapping.mode", "name")
    .saveAsTable(TARGET_TABLE))

print("kolommen:", kolommen)
print("rijen in export:", len(rijen))
print("vp_planning_werk:", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
