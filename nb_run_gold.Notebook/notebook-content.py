# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "73e84d5b-0d7b-4309-87ce-6c79002fb45f",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "6b03991e-820c-4f8b-a8b3-2a5254e310a4",
# META       "known_lakehouses": [
# META         {
# META           "id": "73e84d5b-0d7b-4309-87ce-6c79002fb45f"
# META         },
# META         {
# META           "id": "fb61a486-6ede-4b64-aa69-f1bfd11e02eb"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Fabric notebook (PySpark): orkestratie van alle gold-notebooks en de vernieuwing van het model binnen ÉÉN Spark-sessie.
# Waarom (27/11/2026): in de eerste volledige run duurde pl_silver_to_gold 25 min 23 s, terwijl de notebooks samen
#   ± 20 min werkten; elk notebook als aparte pipeline-activiteit start een eigen Spark-sessie (1 à 2 min opstarten,
#   bv. nb_refresh_model 2 min 19 s voor een vernieuwing van 7 s). Zelfde aanpak als nb_run_silver
#   (notebookutils.notebook.runMultiple); minder sessies betekent ook minder kans op HTTP 430 op de gedeelde F4.
#
# Afhankelijkheden (nagekeken op de tabellen die elk notebook leest):
#   nb_create_calendar  -> lh_gold.common.dim_calendar (leest silver.feestdagen)
#   nb_gold_dim_project -> na de kalender (zoals voorheen in de pipeline)
#   nb_gold_fct_projectie, nb_gold_feiten, nb_gold_security lezen elk gold.dim_project (feiten ook dim_calendar),
#     maar niet elkaars tabellen -> ze draaien tegelijk. (Voorheen liepen ze na elkaar in de pipeline; dat was niet
#     nodig voor de gegevens.)
#   nb_refresh_model    -> pas als alle gold-tabellen geschreven zijn.
# Elk notebook gebruikt zijn eigen standaard-lakehouse (lh_gold) en volledige tabelnamen; de notebooks zelf zijn niet
#   gewijzigd en kunnen nog altijd apart gestart worden.
# Faalt een notebook, dan worden de notebooks die ervan afhangen overgeslagen, de andere lopen door; daarna faalt dit
#   notebook (en dus de pipeline, met herhaalpogingen en melding).

DAG = {
    "activities": [
        {"name": "nb_create_calendar", "path": "nb_create_calendar", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_gold_dim_project", "path": "nb_gold_dim_project", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_create_calendar"]},
        {"name": "nb_gold_fct_projectie", "path": "nb_gold_fct_projectie", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_gold_dim_project"]},
        {"name": "nb_gold_feiten", "path": "nb_gold_feiten", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_gold_dim_project"]},
        {"name": "nb_gold_security", "path": "nb_gold_security", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_gold_dim_project"]},
        {"name": "nb_refresh_model", "path": "nb_refresh_model", "timeoutPerCellInSeconds": 3600,
         "dependencies": ["nb_gold_fct_projectie", "nb_gold_feiten", "nb_gold_security"]},
    ],
    "timeoutInSeconds": 2 * 3600,
    "concurrency": 3,
}

try:
    resultaat = notebookutils.notebook.runMultiple(DAG, {"displayDAGViaGraphviz": False})
except Exception as fout:
    # Overzicht per notebook (RunMultipleFailedException heeft .result), daarna de run laten falen
    resultaat = getattr(fout, "result", None) or {}
    gefaald = {n: i for n, i in resultaat.items() if i.get("exception")}
    print(f"{len(gefaald)} van {len(resultaat)} notebooks faalden:")
    for naam, info in sorted(gefaald.items()):
        melding = str(info["exception"]).strip().splitlines()[0][:300]
        print(f"  {naam}: {melding}")
    geslaagd = sorted(n for n in resultaat if n not in gefaald)
    print(f"Geslaagd ({len(geslaagd)}): {', '.join(geslaagd)}")
    raise

print("Alle notebooks geslaagd:")
for naam, info in resultaat.items():
    print(f"  {naam}: {info.get('exitVal')}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
