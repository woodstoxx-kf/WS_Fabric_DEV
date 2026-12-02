# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# Fabric notebook: vernieuwt het semantisch model sm_Projectstatus na de gold-laag (laatste stap van nb_run_gold, in pl_silver_to_gold).
#
# Waarom een notebook i.p.v. de pipeline-activiteit 'Semantic model refresh' (26/11/2026): die activiteit vraagt een
#   aparte verbinding met aanmelding in de pipeline-editor. Dit notebook gebruikt semantic link (sempy) met de identiteit
#   waarmee de pipeline draait; er is geen extra verbinding nodig.
# Bij een Direct Lake-model leest een refresh ('framing') alleen de nieuwste versie van de gold-tabellen in; er wordt geen
#   data gekopieerd. Het notebook wacht tot de refresh klaar is en faalt als de refresh faalt, zodat de pipeline (en de
#   foutmelding) het ook ziet.

import time

import sempy.fabric as fabric

MODEL = "sm_Projectstatus"
MAX_WACHTTIJD_S = 30 * 60

verzoek = fabric.refresh_dataset(dataset=MODEL, refresh_type="full")
print("refresh gestart:", verzoek)

start = time.time()
while True:
    detail = fabric.get_refresh_execution_details(dataset=MODEL, refresh_request_id=verzoek)
    status = str(getattr(detail, "status", "Unknown"))
    if status not in ("Unknown", "NotStarted", "InProgress"):
        break
    if time.time() - start > MAX_WACHTTIJD_S:
        raise TimeoutError(f"Refresh van {MODEL} na {MAX_WACHTTIJD_S // 60} minuten nog niet klaar (status {status}).")
    time.sleep(15)

print("status:", status, "| duur:", round(time.time() - start), "s")
if status != "Completed":
    raise RuntimeError(f"Refresh van {MODEL} niet gelukt: status {status}. Details: {getattr(detail, 'messages', '')}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
