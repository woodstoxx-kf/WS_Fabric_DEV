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

# Fabric notebook (PySpark): orkestratie van alle bronze -> silver notebooks binnen ÉÉN Spark-sessie.
# Waarom: op een F4-capaciteit (gedeeld met andere workspaces) kunnen maar enkele Spark-sessies tegelijk draaien;
# elk notebook als aparte pipeline-activiteit gaf HTTP 430 (TooManyRequestsForCapacity).
# notebookutils.notebook.runMultiple draait de notebooks als onderdeel van deze sessie, met dezelfde
# afhankelijkheden als voorheen in pl_bronze_to_silver.
#
# Een notebook toevoegen: een regel in DAG["activities"] met name/path = notebooknaam en de notebooks waarvan
# het afhangt (die moeten eerst slagen). Faalt een notebook, dan faalt dit notebook (en dus de pipeline) na afloop;
# notebooks die ervan afhangen worden overgeslagen, de andere lopen door.

DAG = {
    "activities": [
        {"name": "nb_care_tickets", "path": "nb_care_tickets", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_contacten", "path": "nb_contacten", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_dim_aantal_projecten_kbg", "path": "nb_dim_aantal_projecten_kbg", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_dim_bewakingscode", "path": "nb_dim_bewakingscode", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_dim_resource", "path": "nb_dim_resource", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_dim_subproject_map", "path": "nb_dim_subproject_map", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_dim_user", "path": "nb_dim_user", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_fct_aankoop", "path": "nb_fct_aankoop", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_fct_calculatie", "path": "nb_fct_calculatie", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_fct_meetstaat", "path": "nb_fct_meetstaat", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_fct_offertecalculatie", "path": "nb_fct_offertecalculatie", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_fct_open_goedkeuring", "path": "nb_fct_open_goedkeuring", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_feestdagen", "path": "nb_feestdagen", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_klantentevredenheid", "path": "nb_klantentevredenheid", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_opportunities_sf_kbg", "path": "nb_opportunities_sf_kbg", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_productietermijn", "path": "nb_productietermijn", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_statische_lijsten", "path": "nb_statische_lijsten", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_planning_werk", "path": "nb_planning_werk", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_visual_planning", "path": "nb_visual_planning", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_verkoopfacturen", "path": "nb_verkoopfacturen", "timeoutPerCellInSeconds": 3600, "dependencies": []},
        {"name": "nb_dim_artikel", "path": "nb_dim_artikel", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_dim_user"]},
        {"name": "nb_dim_klant", "path": "nb_dim_klant", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_contacten"]},
        {"name": "nb_dim_offerte", "path": "nb_dim_offerte", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_dim_user"]},
        {"name": "nb_dim_project", "path": "nb_dim_project", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_dim_subproject_map", "nb_contacten", "nb_dim_resource", "nb_dim_aantal_projecten_kbg", "nb_statische_lijsten"]},
        {"name": "nb_fct_budgetpost", "path": "nb_fct_budgetpost", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_dim_subproject_map", "nb_dim_aantal_projecten_kbg", "nb_fct_middellijst"]},
        {"name": "nb_fct_klantenpost", "path": "nb_fct_klantenpost", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_verkoopfacturen"]},
        {"name": "nb_fct_middellijst", "path": "nb_fct_middellijst", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_dim_subproject_map", "nb_dim_artikel"]},
        {"name": "nb_fct_projectpost", "path": "nb_fct_projectpost", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_dim_subproject_map", "nb_dim_artikel", "nb_dim_resource"]},
        {"name": "nb_fct_vorderingsstaat", "path": "nb_fct_vorderingsstaat", "timeoutPerCellInSeconds": 3600, "dependencies": ["nb_dim_subproject_map", "nb_verkoopfacturen"]},
    ],
    "timeoutInSeconds": 3 * 3600,
    "concurrency": 4,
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
