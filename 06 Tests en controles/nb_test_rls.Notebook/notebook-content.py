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
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Fabric notebook: test van de beveiliging per gebruiker (rol 'Gebruiker' in sm_Projectstatus) voor ALLE personen.
# Niet opgenomen in de pipeline; handmatig draaien na een wijziging aan de rechten, de rol of de groep (27/11/2026).
#
# Werkwijze
#   1. Verwacht: per persoon berekend uit de gold-tabellen, op dezelfde manier als de rol filtert:
#        project = projectsleutels in security_project (bereik 'project') die in dim_rapportproject (= ProjectenNAV) staan
#        bonus   = idem met bereik 'bonus' en dim_bonusproject (= Bonusprojecten)
#        care    = met care-filter: tickets van de eigen 'toegewezen aan'-namen (security_care); zonder: alle tickets
#        bum     = rijen van pagina_beveiliging als mag_bum_paginas waar is, anders 0
#      Inactieve personen (actief = False) horen niets te zien.
#   2. Werkelijk: per persoon een DAX-query op het model ALSOF die persoon het rapport opent: Power BI REST API
#      executeQueries met impersonatedUserName. Daarbij gelden de rollen waar die persoon lid van is (via de groep
#      SG_projectstatus_gebruikers). Iemand zonder rol krijgt geen toegang (een fout van de API) = niets zien.
#   3. Vergelijking per persoon; het notebook faalt als er een verschil is.
#
# Vereisten: de uitvoerder heeft schrijfrechten op het model (lid/beheerder van de werkruimte) en de tenantinstelling
#   'Semantic model Execute Queries REST API' staat aan (standaard). Het model moet vernieuwd zijn na de laatste run van
#   gold (gebeurt in nb_run_gold), anders vergelijken we gold van vandaag met het model van gisteren.
# Aanname: e-mailadressen in security_user zijn de aanmeldnamen (UPN) in Microsoft 365 (door de klant bevestigd 26/11).

import time

import pandas as pd
import sempy.fabric as fabric
from sempy.fabric.exceptions import FabricHTTPException
from pyspark.sql import functions as F

MODEL = "sm_Projectstatus"
G = "lh_gold.projectstatus."

# --- 1. verwacht
gebruikers = spark.read.table(G + "security_user").select(
    F.lower(F.trim("email")).alias("email"), "persoon", F.coalesce("actief", F.lit(True)).alias("actief"),
    F.coalesce("mag_bum_paginas", F.lit(False)).alias("mag_bum_paginas"),
    F.coalesce("heeft_care_filter", F.lit(False)).alias("heeft_care_filter"),
).filter(F.col("email").isNotNull() & (F.col("email") != ""))

sp = spark.read.table(G + "security_project").select(F.lower(F.trim("email")).alias("email"), "bereik", "key").distinct()
rapport_keys = spark.read.table(G + "dim_rapportproject").select("key").distinct()
bonus_keys = spark.read.table(G + "dim_bonusproject").select("key").distinct()
n_project = (sp.filter(F.col("bereik") == "project").join(rapport_keys, "key").groupBy("email")
             .agg(F.countDistinct("key").alias("project")))
n_bonus = (sp.filter(F.col("bereik") == "bonus").join(bonus_keys, "key").groupBy("email")
           .agg(F.countDistinct("key").alias("bonus")))

care = spark.read.table(G + "fct_care_ticket")
sc = spark.read.table(G + "security_care").select(F.lower(F.trim("email")).alias("email"), "toegewezen_aan").distinct()
# alleen toegewezen_aan van de tickets: fct_care_ticket heeft zelf ook een kolom email (van de klant)
n_care_eigen = (sc.join(care.select("toegewezen_aan"), "toegewezen_aan").groupBy("email")
                .agg(F.count(F.lit(1)).alias("care_eigen")))
n_care_alle = care.count()
n_bum_alle = spark.read.table(G + "pagina_beveiliging").count()

verwacht = (gebruikers.join(n_project, "email", "left").join(n_bonus, "email", "left").join(n_care_eigen, "email", "left")
            .toPandas())
verwacht["project"] = verwacht["project"].fillna(0).astype(int)
verwacht["bonus"] = verwacht["bonus"].fillna(0).astype(int)
verwacht["care_eigen"] = verwacht["care_eigen"].fillna(0).astype(int)  # NaN = geen eigen tickets
verwacht["care"] = [int(e) if f else n_care_alle for e, f in zip(verwacht["care_eigen"], verwacht["heeft_care_filter"])]
verwacht["bum"] = [n_bum_alle if b else 0 for b in verwacht["mag_bum_paginas"]]
# inactief: niets zien (ze horen ook niet in de groep te zitten)
for k in ("project", "bonus", "care", "bum"):
    verwacht.loc[~verwacht["actief"], k] = 0
verwacht = verwacht.drop(columns=["care_eigen"]).sort_values("persoon").reset_index(drop=True)
print(f"{len(verwacht)} personen; care-tickets in totaal {n_care_alle}; rijen pagina_beveiliging {n_bum_alle}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- 2. werkelijk: het model bevragen als elke persoon
DAX = """EVALUATE ROW(
    "project", COUNTROWS(ProjectenNAV),
    "bonus", COUNTROWS(Bonusprojecten),
    "care", COUNTROWS('Woodstoxx Care'),
    "bum", COUNTROWS('Pagina Beveiliging'))"""

werkruimte = fabric.get_workspace_id()
model_id = fabric.resolve_item_id(MODEL, item_type="SemanticModel")
client = fabric.PowerBIRestClient()
pad = f"v1.0/myorg/groups/{werkruimte}/datasets/{model_id}/executeQueries"


def als(email):
    """(resultaat-dict of None, foutmelding of None) van de DAX-query met de identiteit van email."""
    body = {"queries": [{"query": DAX}], "serializerSettings": {"includeNulls": True}, "impersonatedUserName": email}
    for poging in range(3):
        # de sempy-client geeft bij HTTP >= 400 een uitzondering i.p.v. het antwoord; hier per persoon opvangen.
        # RLSNotAuthorizedForModel = deze persoon zit in geen enkele rol van het model (niet in de groep, of de groep
        # niet in de rol) en ziet dus niets.
        try:
            r = client.post(pad, json=body)
        except FabricHTTPException as fout:
            r = getattr(fout, "response", None)
            if r is None:  # oudere sempy zonder .response: de melding zelf teruggeven
                code = "RLSNotAuthorizedForModel" if "RLSNotAuthorizedForModel" in str(fout) else str(fout)[:300]
                return None, f"HTTP-fout: {code}"
        if r.status_code == 429:  # te veel aanvragen: even wachten
            time.sleep(10 * (poging + 1))
            continue
        if r.status_code != 200:
            try:
                code = r.json()["error"]["code"]
            except Exception:
                code = r.text[:300]
            return None, f"HTTP {r.status_code}: {code}"
        res = r.json()["results"][0]
        if "error" in res:
            return None, str(res["error"])[:300]
        rij = res["tables"][0]["rows"][0]
        return {k.strip("[]"): int(v or 0) for k, v in rij.items()}, None
    return None, "te veel aanvragen (HTTP 429)"


rijen = []
for _, p in verwacht.iterrows():
    werkelijk, fout = als(p["email"])
    rij = {"persoon": p["persoon"], "email": p["email"], "actief": p["actief"]}
    for k in ("project", "bonus", "care", "bum"):
        rij[f"{k}_verwacht"] = p[k]
        rij[f"{k}_model"] = None if werkelijk is None else werkelijk.get(k)
    rij["fout"] = fout
    if werkelijk is None:
        # geen toegang tot het model = niets zien: in orde voor inactieven, een probleem voor actieven
        rij["ok"] = not p["actief"]
    else:
        rij["ok"] = all(werkelijk.get(k) == p[k] for k in ("project", "bonus", "care", "bum"))
    rijen.append(rij)

resultaat = pd.DataFrame(rijen)
display(resultaat)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- 3. besluit
fout = resultaat[~resultaat["ok"]]
print(f"In orde: {int(resultaat['ok'].sum())} van {len(resultaat)} personen.")
geen_rol = resultaat[resultaat["fout"].fillna("").str.contains("RLSNotAuthorizedForModel") & resultaat["actief"]]
if len(geen_rol) == int(resultaat["actief"].sum()) and len(geen_rol):
    print("\nGEEN ENKELE actieve persoon zit in een rol: staat de groep SG_projectstatus_gebruikers bij de leden van de "
          "rol 'Gebruiker' (model → Security), en is die wijziging bewaard?")
elif len(geen_rol):
    print(f"\n{len(geen_rol)} actieve personen zitten in geen enkele rol (niet in de groep SG_projectstatus_gebruikers?): "
          + ", ".join(geen_rol["email"]))
if len(fout):
    print("\nVERSCHILLEN:")
    for _, r in fout.iterrows():
        if r["fout"]:
            print(f"  {r['persoon']} ({r['email']}): geen resultaat - {r['fout']}")
        else:
            delen = [f"{k}: model {r[k + '_model']} / verwacht {r[k + '_verwacht']}"
                     for k in ("project", "bonus", "care", "bum") if r[k + "_model"] != r[k + "_verwacht"]]
            print(f"  {r['persoon']} ({r['email']}): " + "; ".join(delen))
    raise AssertionError(f"Beveiliging: {len(fout)} personen wijken af (zie hierboven).")
print("Iedereen ziet precies wat de rechten voorschrijven.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
