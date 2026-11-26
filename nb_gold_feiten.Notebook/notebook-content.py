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

# Fabric notebook (PySpark): Silver -> Gold voor de overige tabellen van het rapport Projectstatus.
#
# Beslissingen (25/11/2026):
#   E1 Alle tabellen van het semantisch model staan in lh_gold.projectstatus (een Direct Lake-model leest uit één lakehouse).
#      Silver-tabellen zonder extra logica worden 1-op-1 gekopieerd (cel 3); geen OneLake-shortcuts.
#   E2 Rijlogica zonder TODAY() zit in de silver-notebooks (o.a. Nog te factureren, Plaatser, Documenten/Link);
#      de kolommen met TODAY() worden hier berekend met 'peildatum' (cel 2).
#   E3 Open goedkeuringsposten: 'Vervallen' op dueDate (zie cel 2, B22).
#
# Peildatum = de peildatum van gold dim_project (= de dag van de run, Europe/Brussels), zodat alle gold-tabellen met
#   dezelfde 'vandaag' rekenen. In Import werden deze kolommen ook alleen bij een refresh herberekend.
# Runvolgorde: na nb_create_calendar (werkdagvlaggen) en nb_gold_dim_project (peildatum) in pl_silver_to_gold.

from pyspark.sql import functions as F

S = "lh_silver.silver."
G = "lh_gold.projectstatus."

peildatum_waarde = spark.read.table(G + "dim_project").agg(F.max("peildatum")).first()[0]
if peildatum_waarde is None:   # vangnet: dim_project leeg -> vandaag (Brussel)
    peildatum_waarde = spark.range(1).select(
        F.to_date(F.from_utc_timestamp(F.current_timestamp(), "Europe/Brussels"))).first()[0]
PEIL = F.lit(peildatum_waarde).cast("date")
print("peildatum:", peildatum_waarde)


def zonder_datums_voor_1900(df):
    """B27 (26/11/2026): Direct Lake (en het semantisch model) kan geen datums vóór 30/12/1899 verwerken; een query die
    zo'n datum raakt, faalt ('DateTime value is outside the transportation protocol's supported range'). In de BC-data zijn
    dat altijd lege datums (01/01/0001) of invoerfouten (bv. een datum CA in 1899). Elke datum vóór 1/1/1900 wordt
    daarom leeg, PAS NET VOOR HET WEGSCHRIJVEN: kolommen die erop steunen (penaliteit, betalingstermijn, bonus, ...) zijn
    dan al berekend zoals in het origineel."""
    from pyspark.sql import types as T
    for veld in df.schema.fields:
        if isinstance(veld.dataType, (T.DateType, T.TimestampType)):
            c = F.col(f"`{veld.name}`")
            df = df.withColumn(veld.name, F.when(c < F.lit("1900-01-01").cast(veld.dataType.simpleString()), F.lit(None)).otherwise(c))
    return df


def schrijf(df, naam):
    df = zonder_datums_voor_1900(df)   # B27, zie hierboven
    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(G + naam))
    print(f"{G}{naam}: {spark.read.table(G + naam).count()} rijen")


def week_index(c):
    """Weeknummer sinds een vaste zondag (4/1/1970), voor DAX DATEDIFF(..., WEEK): DAX telt het aantal overschreden
    weekgrenzen met de week vanaf ZONDAG (niet het aantal dagen / 7)."""
    return F.floor(F.datediff(F.to_date(c), F.lit("1970-01-04").cast("date")) / 7)


def maand_index(c):
    """Voor DAX DATEDIFF(..., MONTH): aantal overschreden maandgrenzen."""
    return F.year(c) * 12 + F.month(c)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# 2. Tabellen met TODAY()-kolommen
# ---------------------------------------------------------------------------

# --- 2a. fct_klantenpost (origineel: Klantenposten) -------------------------------------------------------------
# Aannames (zo in het origineel):
#   - 'Datum Afgesloten' = 01/01/1753 betekent OPEN (BC vult geen lege datum in).
#   - Leeftijd rekent voor ALLE posten (ook afgesloten) vanaf de vervaldatum tot vandaag. Lege vervaldatum: DAX rekent
#     TODAY() - BLANK als een heel groot getal -> '5. > 90d'.
#   - Penaliteit Facturatie: de voorwaarde OR(Open = TRUE(), Datum Afgesloten <> BLANK()) is altijd waar (een open post heeft
#     1753 als datum); alleen een post zonder datum afgesloten en niet open krijgt een lege penaliteit.
#   - B27: na deze berekeningen wordt 'datum_afgesloten' 01/01/0001 (lege BC-datum, 33.806 posten in het origineel) leeg
#     gemaakt bij het wegschrijven. Gevolg in het model: de measure 'Open Facturen' telt die posten mee in de tak
#     'Datum Afgesloten = BLANK()' (resterend bedrag); in het origineel vielen ze buiten beide takken. Te vergelijken met
#     het origineel (3.317.117 op 20/11).
kp = spark.read.table(S + "fct_klantenpost")
verval = F.to_date("vervaldatum")
afgesloten_dt = F.to_date("datum_afgesloten")
dagen_vervallen = F.datediff(PEIL, verval)
kp = (kp
    .withColumn("peildatum", PEIL)
    # Vervallen = IF(AND(Open = TRUE(), Vervaldatum < vandaag), "Ja", "Nee")
    .withColumn("vervallen", F.when(F.coalesce(F.col("open"), F.lit(False)) & (verval < PEIL), "Ja").otherwise("Nee"))
    # Leeftijd = buckets van TODAY() - Vervaldatum
    .withColumn("leeftijd",
        F.when(verval.isNull(), "5. > 90d")
         .when(dagen_vervallen < 0, "1. Niet Vervallen")
         .when(dagen_vervallen <= 30, "2. <= 30d")
         .when(dagen_vervallen <= 60, "3. 31 - 60d")
         .when(dagen_vervallen <= 90, "4. 61 - 90d")
         .otherwise("5. > 90d"))
    # Open/Afgesloten = IF(Datum Afgesloten = 01/01/1753, "Open", "Afgesloten") (lege datum -> "Afgesloten", zoals DAX)
    .withColumn("open_afgesloten", F.when(afgesloten_dt == F.lit("1753-01-01").cast("date"), "Open").otherwise("Afgesloten"))
    # betalingstermijn = afgesloten: dagen van vervaldatum tot afsluiting; anders: dagen van vervaldatum tot vandaag
    .withColumn("betalingstermijn",
        F.when((F.col("open_afgesloten") == "Afgesloten") & afgesloten_dt.isNotNull(), F.datediff(afgesloten_dt, verval))
         .otherwise(F.datediff(PEIL, verval)))
    # Penaliteit Facturatie = (> 90 d: -500; > 60 d: -200; > 30 d: -100; anders 0) x 0,5
    .withColumn("penaliteit_facturatie",
        F.when(F.coalesce(F.col("open"), F.lit(False)) | afgesloten_dt.isNotNull(),
               F.when(F.col("betalingstermijn") > 90, -500.0)
                .when(F.col("betalingstermijn") > 60, -200.0)
                .when(F.col("betalingstermijn") > 30, -100.0)
                .otherwise(0.0) * 0.5))
    # Dagen tot penaliteit = (betalingstermijn - 30) x -1
    .withColumn("dagen_tot_penaliteit", (F.col("betalingstermijn") - 30) * -1))
schrijf(kp, "fct_klantenpost")

# --- 2b. fct_vorderingsstaat (origineel: Vorderingsstaten) --------------------------------------------------------
# Aannames:
#   - Leeftijd = TODAY() - Creatie datum in hele dagen (DAX gaf bij een creatietijdstip een decimaal aantal dagen).
#   - Doorlooptijd = DATEDIFF(Creatie datum, Boekingsdatum of vandaag, WEEK) = aantal weekgrenzen (week vanaf zondag).
#   - Penaliteit VS: lege doorlooptijd -> 0 (BLANK > 9 is onwaar in DAX).
vs = spark.read.table(S + "fct_vorderingsstaat")
eind_vs = F.coalesce(F.to_date("boekingsdatum"), PEIL)
vs = (vs
    .withColumn("peildatum", PEIL)
    .withColumn("leeftijd", F.datediff(PEIL, F.to_date("creatie_datum")))
    .withColumn("doorlooptijd", week_index(eind_vs) - week_index("creatie_datum"))
    # Penaliteit VS = (> 9 weken: -500; > 6: -200; > 3: -100; anders 0) x 0,5
    .withColumn("penaliteit_vs",
        F.when(F.col("doorlooptijd") > 9, -500.0)
         .when(F.col("doorlooptijd") > 6, -200.0)
         .when(F.col("doorlooptijd") > 3, -100.0)
         .otherwise(0.0) * 0.5))
schrijf(vs, "fct_vorderingsstaat")

# --- 2c. fct_open_goedkeuring (origineel: Open goedkeuringsposten) ------------------------------------------------
# B22 / beslissing E3: de DAX-kolom Vervallen = IF([Vervaldatum Factuur] <= TODAY(), "Ja", "Nee") verwees naar een kolom
#   die niet (meer) bestaat; ook de visual in het rapport gebruikt velden die niet in het model staan (Amount, Job_No, Name,
#   Pay_to_Name, Vervaldatum Factuur/Contantkorting). Aanname: 'Vervaldatum Factuur' = dueDate van de goedkeuringspost.
#   Lege dueDate -> "Nee" (geen vervaldatum = niet vervallen). Visual herbouwen bij het opnieuw koppelen van het rapport.
og = spark.read.table(S + "fct_open_goedkeuring")
og = (og
    .withColumn("peildatum", PEIL)
    .withColumn("vervallen", F.when(F.to_date("due_date") <= PEIL, "Ja").otherwise("Nee")))
schrijf(og, "fct_open_goedkeuring")

# --- 2d. fct_care_ticket (origineel: Woodstoxx Care) ---------------------------------------------------------------
# Kleur = 1 als het ticket meer dan 6 maanden geleden gemaakt is (DATEDIFF(Gemaakt, TODAY(), MONTH) > 6 = maandgrenzen)
#   en de status niet '6 Voltooid' of '7 Verloren' is; anders 0. Vergelijking hoofdletterongevoelig; lege status telt als
#   'niet voltooid' (BLANK <> x). Documenten en Link komen al uit silver (E2).
#   Lege 'Gemaakt' -> 0 (aanname; DAX zou TODAY() - BLANK als heel lang open rekenen, komt in de praktijk niet voor).
care = spark.read.table(S + "care_tickets")
status_care = F.upper(F.trim(F.coalesce(F.col("status"), F.lit(""))))
care = (care
    .withColumn("peildatum", PEIL)
    .withColumn("kleur",
        F.when(((maand_index(PEIL) - maand_index("gemaakt")) > 6) & ~status_care.isin("6 VOLTOOID", "7 VERLOREN"), 1)
         .otherwise(0)))
schrijf(care, "fct_care_ticket")

# --- 2e. dim_productietermijn (origineel: Productietermijn) --------------------------------------------------------
# Leverdatum = de n-de werkdag NA vandaag (n = Productietermijn in werkdagen), gezocht binnen de 3 x n dagen na vandaag
#   (GENERATESERIES(1, n x 3) in het origineel; vinden er minder dan n werkdagen plaats, dan de laatste gevonden werkdag).
#   Werkdag = maandag-vrijdag en geen datum uit de lijst 'Feestdagen' (common.dim_calendar.is_werkdag);
#   Leverdatum verweerde kleuren idem met de lijst 'Feestdagen verweerde kleuren' (is_werkdag_verweerde_kleuren).
#   n leeg of 0 -> lege leverdatum (lege reeks in DAX).
# Datum Levering = Leverdatum verweerde kleuren als de afwerking 'verweerde' bevat (hoofdletterongevoelig), anders Leverdatum.
# Leverdatum WXX = Datum Levering afgerond naar de leverdag: ma/di -> dinsdag, wo/do -> donderdag, vr/za/zo -> dinsdag erna.
# Let op: silver heeft ook 'datum_levering_wxx' = de kolom uit de Excel zelf; het rapport gebruikt de DAX-kolom
#   'Leverdatum WXX' = hier leverdatum_wxx.
pt = spark.read.table(S + "productietermijn").withColumn("_rij", F.monotonically_increasing_id())
kal = spark.read.table("lh_gold.common.dim_calendar").select(
    F.col("Date").alias("_d"), "is_werkdag", "is_werkdag_verweerde_kleuren")
n = F.col("productietermijn_in_werkdagen")
kandidaten = (pt.select("_rij", "productietermijn_in_werkdagen")
    .filter(n > 0)
    .join(kal, (F.col("_d") > PEIL) & (F.col("_d") <= F.date_add(PEIL, (n * 3).cast("int"))), "inner"))


def nde_werkdag(vlag, naam):
    from pyspark.sql import Window
    w = Window.partitionBy("_rij").orderBy("_d")
    return (kandidaten.filter(F.col(vlag))
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") <= n)
        .groupBy("_rij").agg(F.max("_d").alias(naam)))


pt = (pt
    .join(nde_werkdag("is_werkdag", "leverdatum"), "_rij", "left")
    .join(nde_werkdag("is_werkdag_verweerde_kleuren", "leverdatum_verweerde_kleuren"), "_rij", "left")
    .withColumn("datum_levering",
        F.when(F.lower(F.coalesce(F.col("afwerking"), F.lit(""))).contains("verweerde"), F.col("leverdatum_verweerde_kleuren"))
         .otherwise(F.col("leverdatum"))))
dag = (F.dayofweek("datum_levering") + 5) % 7 + 1      # maandag = 1 ... zondag = 7 (DAX WEEKDAY(d, 2))
pt = (pt
    .withColumn("leverdatum_wxx",
        F.when(dag <= 2, F.date_add("datum_levering", (2 - dag).cast("int")))
         .when(dag <= 4, F.date_add("datum_levering", (4 - dag).cast("int")))
         .otherwise(F.date_add("datum_levering", (9 - dag).cast("int"))))
    .withColumn("peildatum", PEIL)
    .drop("_rij"))
schrijf(pt, "dim_productietermijn")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# 3. 1-op-1-kopieën van silver (beslissing E1): tabellen die het rapport gebruikt en geen extra gold-logica hebben.
#    Een tabel toevoegen = één regel. Bewust NIET gekopieerd (niet gebruikt in het rapport of al verwerkt in een andere
#    tabel): dim_contact, dim_resource, dim_user, dim_hoofdproject, dim_subproject_map, dim_aantal_projecten_kbg,
#    fct_meetstaat, verkoopfacturen(_2), planning_werk (-> fct_planning_dag), feestdagen (-> dim_calendar),
#    projectie_v2_index (vervalt door D1), ref_*-tabellen (gebruikt in gold dim_project).
# ---------------------------------------------------------------------------
KOPIEEN = [
    "dim_artikel",              # Artikelen
    "dim_bewakingscode",        # Bewakingscodes
    "dim_klant",                # Klanten
    "dim_offerte",              # Offertes
    "fct_aankoop",              # AankoopPosten
    "fct_budgetpost",           # BudgetPosten
    "fct_calculatie",           # Calculatie
    "fct_middellijst",          # Middellijst
    "fct_offertecalculatie",    # Offertecalculatie (measures Offertebedrag / Totaalkost offerte)
    "fct_projectpost",          # ProjectPosten (en ProjectPosten (2): zelfde data)
    "fact_klantentevredenheid", # Klantentevredenheid Submission
    "sf_opportunity_kbg",       # Opportunities SF KBG
    "pagina_beveiliging",       # Pagina Beveiliging
    "visual_planning",          # Visual Planning
]
for naam in KOPIEEN:
    schrijf(spark.read.table(S + naam), naam)

# ref_marge (What-if-parameter 'Marge' van het origineel, beslissing G1/G2, 26/11/2026): in het origineel een berekende
#   tabel GENERATESERIES(0, 1, 0.01) met measure 'Waarde van Marge' = SELECTEDVALUE(Marge[Marge], 0.33). Direct Lake
#   ondersteunt geen berekende tabellen, dus hier als vaste tabel: 101 waarden 0,00 ... 1,00. De measure blijft in het model.
#   Afronding op 2 decimalen, zodat 0.33 exact als waarde bestaat (zoals GENERATESERIES met stap 0.01 in DAX).
schrijf(spark.range(0, 101).select(F.round(F.col("id") / 100, 2).cast("double").alias("marge")), "ref_marge")

# measure_tabel (G1): in het origineel stonden 88 measures in de tabel 'Measures 1' (een lege Import-tabel). Direct Lake
#   kan geen tabel zonder bron hebben; deze tabel van één rij is alleen de 'drager' van die measures in het model.
schrijf(spark.range(1).select(F.lit(1).alias("measure_drager")), "measure_tabel")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle (vergelijken met het origineel; TODAY()-kolommen schuiven met de peildatum)
print("peildatum:", peildatum_waarde)
k = spark.read.table(G + "fct_klantenpost")
print("klantenposten per leeftijd (open posten):")
k.filter("open").groupBy("leeftijd").agg(F.count("*").alias("n"), F.round(F.sum("resterend_bedrag"), 0).alias("resterend")).orderBy("leeftijd").show()
print("klantenposten vervallen:"); k.groupBy("vervallen").count().show()
print("penaliteit facturatie totaal:", k.agg(F.sum("penaliteit_facturatie")).first()[0])
v = spark.read.table(G + "fct_vorderingsstaat")
print("vorderingsstaten penaliteit VS totaal:", v.agg(F.sum("penaliteit_vs")).first()[0])
v.groupBy("penaliteit_vs").count().orderBy("penaliteit_vs").show()
print("open goedkeuringsposten vervallen:"); spark.read.table(G + "fct_open_goedkeuring").groupBy("vervallen").count().show()
print("care kleur:"); spark.read.table(G + "fct_care_ticket").groupBy("kleur").count().show()
print("productietermijn:")
spark.read.table(G + "dim_productietermijn").select("afwerking", "productietermijn_in_werkdagen", "leverdatum",
    "leverdatum_verweerde_kleuren", "datum_levering", "leverdatum_wxx").orderBy("afwerking").show(50, truncate=False)
a = spark.read.table(G + "fct_aankoop")
print("aankoop per jaar (boekingsdatum):")
a.groupBy(F.year("boekingsdatum").alias("jaar")).agg(F.round(F.sum("nog_te_factureren"), 0).alias("nog_te_factureren"),
    F.round(F.sum("openstaand_bedrag2"), 0).alias("openstaand_bedrag2")).orderBy("jaar").show()
m = spark.read.table(G + "fct_middellijst")
print("middellijst:", m.agg(F.round(F.sum("nog_te_verwerken"), 0), F.round(F.sum("nog_te_verwerken_kost_ca"), 0)).first())
pp = spark.read.table(G + "fct_projectpost")
print("projectposten met plaatser:", pp.filter(F.col("plaatser").isNotNull()).count(), "van", pp.count())
print("budgetposten met middellijst = 1:", spark.read.table(G + "fct_budgetpost").filter("middellijst = 1").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
