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

# Fabric notebook (PySpark): beveiliging per gebruiker (dynamische RLS) voor het rapport Projectstatus.
#
# Vervangt de 25 vaste RLS-rollen van het originele model door tabellen waarop één dynamische rol in het semantisch model
# filtert met USERPRINCIPALNAME() (= het e-mailadres van de aangemelde gebruiker).
#
# Beslissingen (26/11/2026):
#   F1 De regels worden HIER al toegepast op de projecten: security_project bevat per persoon en bereik de lijst van
#      projectsleutels. Het model zoekt alleen nog op (eenvoudige, snelle DAX; per persoon controleerbaar).
#   F2 Twee bereiken voor projecten: 'project' (rapport, origineel ProjectenNAV) en 'bonus' (bonuspagina's, origineel
#      Bonusprojecten). In het model krijgt de bonuspagina een eigen tabel dim_bonusproject (rijen van gold dim_project
#      met is_bonus_project) met een eigen filter op bereik 'bonus'.
#   F3 De regels staan in lh_silver.silver.ref_security_persoon / ref_security_regel (nb_statische_lijsten); daar staat
#      ook de optie om ze later naar een SharePoint-lijst te verhuizen.
#   F4 B23 en B24 verbeterd, de andere eigenaardigheden van de originele rollen letterlijk overgenomen: zie de toelichting
#      bij ref_security_regel in nb_statische_lijsten.
#   F5 Wie alles mag zien (directie, BI-team): lid van de werkruimte (RLS geldt niet voor beheerders/leden/bijdragers),
#      of een regel 'alles' als die persoon alleen via de app kijkt.
#
# Bronnen : lh_silver.silver.ref_security_persoon, ref_security_regel; lh_gold.projectstatus.dim_project
# Doelen  : lh_gold.projectstatus.security_user     (één rij per persoon: e-mail, naam, mag_bum_paginas, care-filter ja/nee)
#           lh_gold.projectstatus.security_project  (persoon, email, bereik project|bonus, key)
#           lh_gold.projectstatus.security_care     (persoon, email, toegewezen_aan)
# Runvolgorde: na nb_gold_dim_project (pl_silver_to_gold)
#
# Rolfilters in het semantisch model (volgende stap, ter info):
#   dim_project      : [key] IN CALCULATETABLE(VALUES(security_project[key]),
#                        security_project[email] = USERPRINCIPALNAME(), security_project[bereik] = "project")
#   dim_bonusproject : idem met bereik "bonus"
#   fct_care_ticket  : als de gebruiker een care-filter heeft: [toegewezen_aan] IN zijn lijst uit security_care, anders alles
#   pagina_beveiliging: alleen zichtbaar als security_user[mag_bum_paginas] voor de gebruiker waar is
#   E-mailadressen worden in het model hoofdletterongevoelig vergeleken (DAX); hier in kleine letters opgeslagen.
#
# Aannames:
#   - Een persoon zonder e-mailadres (nog niet aangevuld door de klant) staat wel in de tabellen, maar het model kan hem
#     niet koppelen aan een aanmelding: hij ziet niets.
#   - Regels worden vergeleken met de kolommen epl, ipl en project_type van gold dim_project (van het project zelf, zoals
#     de originele filters op ProjectenNAV/Bonusprojecten), hoofdletterongevoelig na trim.
#   - Bereik 'project' wordt toegepast op alle rijen van dim_project (de rapportfilter is_rapport_project zit in het
#     model/rapport), bereik 'bonus' alleen op rijen met is_bonus_project.

from pyspark.sql import functions as F

S = "lh_silver.silver."
G = "lh_gold.projectstatus."


def sleutel(c):
    return F.upper(F.trim(F.col(c)))


persoon = (spark.read.table(S + "ref_security_persoon")
    .withColumn("email", F.lower(F.trim(F.col("email")))))
regel = spark.read.table(S + "ref_security_regel")
# Niet-actieve personen (bevestigd door de klant, 26/11/2026): hun regels tellen niet mee, ze krijgen geen toegang.
#   Ze blijven in security_user (actief = False) ter documentatie.
regel = regel.join(persoon.filter(F.coalesce(F.col("actief"), F.lit(True))).select("persoon"), "persoon", "inner")
p = spark.read.table(G + "dim_project").select("key", "projectnummer", "epl", "ipl", "project_type", "is_bonus_project")

# Controle op de regels zelf: onbekend bereik/regeltype of persoon zonder rij in ref_security_persoon
onbekend = regel.filter(~F.col("bereik").isin("project", "bonus", "care")
                        | ~F.col("regeltype").isin("epl", "ipl", "projecttype", "toegewezen", "alles"))
zonder_persoon = regel.join(persoon, "persoon", "left_anti")
assert onbekend.count() == 0, "onbekend bereik of regeltype in ref_security_regel"
assert zonder_persoon.count() == 0, "regel voor een persoon die niet in ref_security_persoon staat"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# security_project: regels toepassen op dim_project
# ---------------------------------------------------------------------------
proj_regels = regel.filter(F.col("bereik").isin("project", "bonus")).withColumn("_w", sleutel("waarde"))
kolom_per_type = {"epl": "epl", "ipl": "ipl", "projecttype": "project_type"}

delen = []
for regeltype, kolom in kolom_per_type.items():
    r = proj_regels.filter(F.col("regeltype") == regeltype)
    delen.append(r.join(p, sleutel(kolom) == F.col("_w"), "inner").select("persoon", "bereik", "key"))
# 'alles': alle projecten binnen het bereik
delen.append(proj_regels.filter(F.col("regeltype") == "alles").crossJoin(p.select("key", "is_bonus_project"))
             .select("persoon", "bereik", "key"))

sp = delen[0]
for d in delen[1:]:
    sp = sp.unionByName(d)
# Bereik 'bonus' alleen voor bonusprojecten (origineel Bonusprojecten = projecten zonder MARKETING / R EN D / SAMPLE)
sp = (sp.join(p.select("key", "is_bonus_project"), "key")
        .filter((F.col("bereik") == "project") | F.col("is_bonus_project"))
        .select("persoon", "bereik", "key").distinct()
        .join(persoon.select("persoon", "email"), "persoon", "left"))

(sp.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(G + "security_project"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# security_care en security_user
# ---------------------------------------------------------------------------
# Care: wie een of meer care-regels heeft, ziet alleen de tickets die aan die naam/namen toegewezen zijn; wie er geen heeft,
# ziet alle tickets (zoals het origineel). De vergelijking met fct_care_ticket[toegewezen_aan] gebeurt in het model.
sc = (regel.filter((F.col("bereik") == "care") & (F.col("regeltype") == "toegewezen"))
      .select("persoon", F.trim(F.col("waarde")).alias("toegewezen_aan")).distinct()
      .join(persoon.select("persoon", "email"), "persoon", "left"))
(sc.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(G + "security_care"))

su = (persoon
    .join(sc.select("persoon").distinct().withColumn("heeft_care_filter", F.lit(True)), "persoon", "left")
    .join(regel.filter((F.col("bereik") == "project") & (F.col("regeltype") == "alles")).select("persoon").distinct()
          .withColumn("ziet_alle_projecten", F.lit(True)), "persoon", "left")
    .withColumn("heeft_care_filter", F.coalesce(F.col("heeft_care_filter"), F.lit(False)))
    .withColumn("ziet_alle_projecten", F.coalesce(F.col("ziet_alle_projecten"), F.lit(False)))
    .withColumn("email_ontbreekt", F.col("email").isNull() | (F.col("email") == "")))
(su.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(G + "security_user"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle: zichtbare rijen per persoon, te vergelijken met de originele rollen (Roles=<persoon> op het originele model).
# 'project' telt alleen rapportprojecten (= rijen van ProjectenNAV); 'bonus' de bonusprojecten.
rapport = spark.read.table(G + "dim_project").select("key", "is_rapport_project")
tel = (spark.read.table(G + "security_project").join(rapport, "key")
       .groupBy("persoon")
       .agg(F.sum(F.when((F.col("bereik") == "project") & F.col("is_rapport_project"), 1).otherwise(0)).alias("project"),
            F.sum(F.when(F.col("bereik") == "bonus", 1).otherwise(0)).alias("bonus")))
care = spark.read.table(G + "fct_care_ticket").select(F.upper(F.trim("toegewezen_aan")).alias("_t"))
care_tel = (spark.read.table(G + "security_care").select("persoon", F.upper(F.trim("toegewezen_aan")).alias("_t"))
    .join(care, "_t", "inner")
    .groupBy("persoon").agg(F.count("*").alias("care")))
(spark.read.table(G + "security_user").select("persoon", "actief", "email_ontbreekt", "mag_bum_paginas", "heeft_care_filter")
    .join(tel, "persoon", "left").join(care_tel, "persoon", "left")
    .orderBy("persoon").show(30, truncate=False))
print("care-tickets totaal (zonder care-filter):", care.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
