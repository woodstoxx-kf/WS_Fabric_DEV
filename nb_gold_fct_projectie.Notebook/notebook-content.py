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

# Fabric notebook (PySpark): Gold -> Gold voor de projectie (rapport Projectstatus).
#
# Doelen : lh_gold.projectstatus.fct_projectie_dag  (één rij per projectieproject per dag)
#          lh_gold.projectstatus.fct_planning_dag   (één rij per Visual Planning-taak per dag)
# Bronnen: lh_gold.projectstatus.dim_project (gold, met backorder / resterende_uren / peildatum),
#          lh_silver.silver.planning_werk (Visual Planning-export 'Planning Werk')
# Runvolgorde: na nb_gold_dim_project (pl_silver_to_gold)
#
# Beslissingen (25/11/2026):
#   D1 Eén projectiemethode: fct_projectie_dag volgt de berekende tabel 'Projectie Projecten' (op basis van 'Projecten (4)')
#      en vervangt ook 'Projectie v2' en de ±35 kolommen 'Plaatsing MM/JJJJ' van ProjectenNAV. Daarmee verdwijnen:
#        B1  Projectie v2 kende alleen 08/2023-12/2025 (geen projectie voor 2026)
#        B2  Gepresteerd v2 had alleen IF-takken voor 2021-2024 (wordt een measure op fct_projectpost x kalender)
#        B3  Plaatsing 09/JJJJ testte op MONTH(...) = 5
#        B4  DATE(..., 9, 31) bestaat niet (DAX rolt door naar 1/10)
#        B5  Novembertak met Einddatum > 30/10 gaf een negatieve waarde
#        B19 filter Status <> "Afgesloten" in Projectie v2 werkte niet (de status heet "4. Afgesloten")
#      Gevolg: de pagina's die Projectie v2 gebruikten (Dashboard Floorz, Overzicht Plaatsing) krijgen dezelfde projectie als
#      het Dashboard. Projectie v2 sloot ook Extra status "9B - VOORLOPIGE OPLE" uit; Projecten (4) niet -> vervalt.
#   D2 Spreiden over KALENDERDAGEN (weekends en verlof inbegrepen), zoals het origineel.
#   D3 Projecten met een verstreken (of lege) einddatum: alles komt op de peildatum, zoals het origineel; kolom
#      is_achterstallig maakt die piek zichtbaar of filterbaar (25/11/2026 in het origineel: 145 projecten, 894 dagen,
#      1,65 mln op één dag).
#
# Niet in dit notebook (volgen in het semantisch model):
#   - measures Gepresteerd (dagen per boekingsmaand), Projectie, Totaal (= gepresteerd + projectie),
#     'Projectie + omzet JJJJ' / 'Projectie + gepresteerd JJJJ'.
#   - B20: measures met een hard gecodeerd jaar (2024-2027, Gemiddelde vorig/huidig jaar) worden relatief t.o.v. vandaag.
#   - 'Aantal projecten in uitvoering' (Kalender) wordt een measure op gold dim_project (is_workload_project,
#     maand_opstart, maand_einde). Kalender[projectie] vervalt (niet gebruikt in het rapport).

from pyspark.sql import functions as F

G = "lh_gold.projectstatus."
S = "lh_silver.silver."

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# 1. fct_projectie_dag (origineel: 'Projecten (4)' + berekende tabel 'Projectie Projecten')
# ---------------------------------------------------------------------------
# Projecten (4) = gold dim_project met is_projectie_project: niet Completed, hoofdproject, Extra status niet
#   9-COMM. AFGESLOTEN, begin-/einddatum niet 1753 en Optelling <> 0 (vlag gezet in silver + gold).
# Backorder en Resterende uren: gold dim_project (B15/A2: uren van het hele hoofdproject, trap/trede eruit tenzij plaatsing).
# Peildatum = de peildatum van gold dim_project (= TODAY() van de run), zodat beide tabellen dezelfde dag gebruiken.
p = (spark.read.table(G + "dim_project")
     .filter("is_projectie_project")
     .select("key", "projectnummer", "begindatum", "einddatum", "backorder", "resterende_uren", "peildatum"))

# M van Projecten (4): Begindatum/Einddatum 01/01/0001 -> DateTime.LocalNow(). Silver maakte 0001 (en 1753) leeg, dus
#   hier: lege datum -> peildatum. (1753 komt niet voor: uitgesloten door is_projectie_project.)
begin = F.coalesce(F.col("begindatum"), F.col("peildatum"))
einde = F.coalesce(F.col("einddatum"), F.col("peildatum"))

proj = (p
    # Startdatum = IF(Begindatum <= TODAY(), TODAY(), Begindatum); Stopdatum = IF(Einddatum <= TODAY(), TODAY(), Einddatum)
    .withColumn("startdatum", F.when(begin <= F.col("peildatum"), F.col("peildatum")).otherwise(begin))
    .withColumn("stopdatum", F.when(einde <= F.col("peildatum"), F.col("peildatum")).otherwise(einde))
    # Resterende dagen (kalenderdagen, D2) = 1 als start = stop, anders DATEDIFF(start, stop) + 1
    .withColumn("aantal_dagen",
        F.when(F.col("startdatum") == F.col("stopdatum"), F.lit(1))
         .otherwise(F.datediff("stopdatum", "startdatum") + 1))
    # D3: alles wat op de peildatum gestapeld wordt omdat het einde voorbij of onbekend is
    .withColumn("is_achterstallig", F.col("einddatum").isNull() | (F.col("einddatum") < F.col("peildatum")))
    # Backorder per dag = Backorder / Resterende dagen; Resterende werkdagen per dag = Resterende uren / 8 / Resterende dagen
    .withColumn("omzet_projectie", F.col("backorder") / F.col("aantal_dagen"))
    .withColumn("dagen_projectie", F.col("resterende_uren") / 8 / F.col("aantal_dagen")))

# Aanname (zoals het origineel): begint een project in de toekomst maar ligt het einde vóór de start (bv. begin volgend jaar,
#   einde voorbij -> stopdatum = peildatum), dan is startdatum > stopdatum en levert CALENDAR/FILTER geen enkele dag op:
#   het project valt uit de projectie. Ze worden hieronder geteld en gemeld, niet gecorrigeerd.
zonder_dagen = proj.filter(F.col("startdatum") > F.col("stopdatum"))

fct_projectie_dag = (proj
    .filter(F.col("startdatum") <= F.col("stopdatum"))
    .withColumn("datum", F.explode(F.sequence(F.col("startdatum"), F.col("stopdatum"), F.expr("interval 1 day"))))
    .select("key", "projectnummer", "datum", "omzet_projectie", "dagen_projectie", "is_achterstallig",
            "startdatum", "stopdatum", "aantal_dagen", "peildatum"))
# Kolommen Verkoper, IPL, EPL, Project type, Klantgroep van het origineel komen via de relatie key -> dim_project.

(fct_projectie_dag.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(G + "fct_projectie_dag"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# 2. fct_planning_dag (origineel: berekende tabel 'Projectie Planning' op 'Planning Werk')
# ---------------------------------------------------------------------------
# Origineel:
#   CALENDAR(DATE(2023,1,1), MAX('Planning Werk'[End date])) x 'Planning Werk',
#   FILTER [Start date] <= [Date] && [End date] >= [Date]  ->  Taak = 'Planning Werk'[Resource], Datum, Project = Projectnr
# Aannames:
#   - 'Taak' in het origineel is de kolom RESOURCE van Planning Werk (niet de kolom Taak); zo overgenomen. De kolom taak
#     van Visual Planning staat er apart bij als taak_vp.
#   - Start/End date zijn tijdstippen. DAX vergelijkt met [Date] om middernacht: de startdag telt alleen mee als de start om
#     00:00 is (anders begint de reeks de dag erna); de einddag telt mee zodra er een einde op die dag is. Zo nagebouwd.
#   - Dagen vóór 1/1/2023 vallen weg (begin van de CALENDAR in het origineel).
#   - Taken zonder geldige start- of einddatum (null in silver) vallen weg, zoals in DAX (vergelijking met BLANK).
#   - Let op: de Visual Planning-export werkt momenteel niet; bronze bevat een oudere kopie (zie nb_bronze_planning_werk).
pw = spark.read.table(S + "planning_werk").filter(F.col("start_date").isNotNull() & F.col("end_date").isNotNull())

start_dag = F.to_date("start_date")
eerste_dag = F.when(F.col("start_date") == start_dag.cast("timestamp"), start_dag).otherwise(F.date_add(start_dag, 1))
eerste_dag = F.greatest(eerste_dag, F.lit("2023-01-01").cast("date"))
laatste_dag = F.to_date("end_date")

fct_planning_dag = (pw
    .withColumn("_van", eerste_dag)
    .withColumn("_tot", laatste_dag)
    .filter(F.col("_van") <= F.col("_tot"))
    .withColumn("datum", F.explode(F.sequence(F.col("_van"), F.col("_tot"), F.expr("interval 1 day"))))
    .select(F.col("resource").alias("taak"), "datum", F.col("projectnr").alias("projectnummer"),
            F.col("taak").alias("taak_vp"), "pl", "start_date", "end_date"))

(fct_planning_dag.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(G + "fct_planning_dag"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle
fpd = spark.read.table(G + "fct_projectie_dag")
print("projectieprojecten (is_projectie_project):", p.count())
print("  zonder dagen (start > stop, vallen weg zoals in het origineel):", zonder_dagen.count())
print("fct_projectie_dag rijen:", fpd.count(), "| periode:", fpd.agg(F.min("datum"), F.max("datum")).first())
# Totaal per project moet gelijk zijn aan backorder en resterende uren / 8 van dim_project
tot = fpd.agg(F.round(F.sum("omzet_projectie"), 0).alias("omzet"), F.round(F.sum("dagen_projectie"), 0).alias("dagen")).first()
ref = (proj.filter(F.col("startdatum") <= F.col("stopdatum"))
       .agg(F.round(F.sum("backorder"), 0).alias("backorder"), F.round(F.sum("resterende_uren") / 8, 0).alias("dagen")).first())
print("som omzet_projectie:", tot["omzet"], "| som backorder:", ref["backorder"])
print("som dagen_projectie:", tot["dagen"], "| som resterende uren / 8:", ref["dagen"])
print("per jaar:")
(fpd.groupBy(F.year("datum").alias("jaar"))
    .agg(F.round(F.sum("omzet_projectie"), 0).alias("omzet"), F.round(F.sum("dagen_projectie"), 0).alias("dagen"),
         F.count("*").alias("rijen"))
    .orderBy("jaar").show())
print("op de peildatum (piek D3):")
(fpd.filter(F.col("datum") == F.col("peildatum")).groupBy("is_achterstallig")
    .agg(F.countDistinct("projectnummer").alias("projecten"), F.round(F.sum("dagen_projectie"), 0).alias("dagen"),
         F.round(F.sum("omzet_projectie"), 0).alias("omzet"))
    .show())
fpl = spark.read.table(G + "fct_planning_dag")
print("fct_planning_dag rijen:", fpl.count(), "| periode:", fpl.agg(F.min("datum"), F.max("datum")).first())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
