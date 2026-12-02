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

# Fabric notebook (PySpark): Silver -> Gold voor de projectdimensie 'dim_project' (rapport Projectstatus).
#
# Beslissing A1 (25/11/2026): één brede gold-tabel die ProjectenNAV, Projecten en Projecten (4) vervangt:
#   = silver dim_project (alle rijlogica, vlaggen) + de kolommen die in het origineel over tabellen heen aggregeren
#     (berekende DAX-kolommen van ProjectenNAV en de M-joins van Projecten / Projecten (4)).
# Beslissing C1 (25/11/2026): ook de bonuskolommen van Bonusprojecten staan in deze tabel (cel 4); 'Bonusprojecten' is
#   deze tabel met filter is_bonus_project. Beslissingen C2, C3 en B18: zie cel 4.
#   Direct Lake ondersteunt geen berekende kolommen, daarom worden ze hier berekend.
#
# Bronnen : lh_silver.silver.dim_project, fct_budgetpost, fct_projectpost, fct_aankoop, fct_klantenpost,
#           ref_bonus_persoon, ref_bonus_projecttype, ref_bonus_bum, ref_bonus_schijf, ref_bonus_parameter
#           (referentietabellen voor de bonus, gemaakt door nb_statische_lijsten)
# Doel    : lh_gold.projectstatus.dim_project   (één rij per BC-project, zelfde sleutel 'key' als silver)
# Runvolgorde: na nb_run_silver (pl_silver_to_gold)
#
# Beslissingen en aannames (zie ook het commentaar per kolom):
#   B15 Eén definitie van de uren voor Workload, Projectie én ProjectenNAV (het origineel had er twee):
#       - Voorziene uren   = som(budgetsleutel x kost) / 40 op bewakingscode 100 en 300 (fct_budgetpost.gecorrigeerd_bedrag,
#                            zoals de M-helper 'Budgetposten Uren' en zoals Budget; de DAX-measure gebruikte de kost zonder
#                            budgetsleutel).
#       - Trap/trede       = regels met 'trap' of 'trede' in de omschrijving tellen niet mee, BEHALVE als de omschrijving ook
#                            'plaatsing' bevat; hoofdletterongevoelig (zoals de DAX-measure; verfijnt B8).
#       - Gepresteerde uren= code 300: kost / 40 (met dezelfde trap/trede-filter); code 100: aantal als eenheid = UUR,
#                            anders kost / 40 (zoals de DAX-measure; M keek naar type = Resource). Alleen boekingssoort Usage.
#   A2 Graan van de uren: alle kolommen per hoofdproject (hoofdproject + zijn deelprojecten) staan alleen op de rij van het
#       hoofdproject (projectnummer = hoofdproject). Deelprojecten krijgen null (of 0 waar het origineel 0 gaf).
#       Afwijking: in het origineel herhaalde 'Gepresteerde uren' de waarde van het hoofdproject op elk deelproject (som over
#       rijen telde dubbel: 9,2 mln uren op deelprojecten tegenover 1,06 mln op hoofdprojecten op 20/11), en 'Voorziene
#       Uren' rekende per eigen project. Nu tellen voorziene en gepresteerde uren op hetzelfde niveau.
#   B16 'Nominale Marge uitvoering' deelde de Marge PL hoofdproject nog eens door 100, terwijl M de marge al door 100 deelde.
#       Hier zonder de tweede deling.
#   B17 'Niet ingeplande dagen' testte op datum 01/01/1753, maar M had die datums al leeg gemaakt: de kolom was altijd leeg.
#       Hier de bedoeling: voorziene dagen van hoofdprojecten zonder begin- of einddatum (leeg, 0001 of 1753).
#   DAX deelt door BLANK/0 als oneindig (∞); hier geeft een deling door 0 of null altijd null.
#   TODAY(): kolommen die in DAX TODAY() gebruiken, rekenen met 'peildatum' = de datum (Europe/Brussels) waarop dit notebook
#       draait. In Import werden ze ook alleen bij een refresh herberekend, dus hetzelfde gedrag bij een dagelijkse run.
#   Rijen: alle projecten uit silver, zonder filter. De rapportvarianten blijven vlaggen (is_rapport_project, is_bonus_project,
#       is_workload_project, is_projectie_project). is_workload_project / is_projectie_project worden hier OVERSCHREVEN met
#       de silver-vlag EN de M-filter 'Optelling <> 0' (Workload ook Datum Opstart niet leeg).
#   69 projecten zijn in BC geen deelproject maar verwijzen naar een ander hoofdproject (projectnummer <> hoofdproject).
#       Door A2 krijgen ze geen aggregaten per hoofdproject; in het origineel herhaalden ze de uren van dat hoofdproject
#       (20.696 gepresteerde uren dubbel geteld op 20/11).
#   omzet_gefactureerd = [Totaal gefactureerd] (projectposten Sale). De measure 'Omzet' telde er ook 'Facturen DBFACT'
#       (Excel factuurdata 18-19) bij; die bron is geschrapt (niet meer relevant volgens de klant).
#   Marge NC = (gefactureerd - kosten) / gefactureerd geeft extreme waarden bij een bijna-nul gefactureerd bedrag; zo ook in
#       het origineel (daar overloopt de som zelfs). Niet afgevlakt.
#   Gestart steunt op de silver-status, dus met B6 ('5. Verloren' blijft '5. Verloren').
#   Validatie tegen het origineel (25/11/2026, cache 20/11): budget, te factureren, middellijsten, nominale marge PL/sales,
#       gestart, aandeel eigen plaatsing, delta orderentry/budget en gepresteerde uren per boekingsjaar 2019-2025 gelijk;
#       verschillen verklaard door B6/B15/A2/B16/B17 en nieuwe data.
#
# Niet in deze tabel (bewust):
#   - Potentiële bonus EPL/IPL, Staffel, Marge gecorrigeerd, Te gebruiken marge, Variabel loon Robbe Calculator (niet
#     gebruikt in het rapport; zie cel 4 'Bonus').
#   - Plaatsing-maandkolommen (Plaatsing 08/2023 ... 2025) -> volgen in fct_projectie_dag.
#   - Projecten (4): Startdatum, Stopdatum, Backorder per dag, Resterende werkdagen per dag -> fct_projectie_dag.
#   - ranking (RANKX) -> measure in het semantisch model; 'Marge' steunt op de What-if-parameter -> model.
#   - Niet gebruikt in het rapport en door geen enkele measure: Gepasseerde omzet, Gepaseerde omzet, Aantal te verwerken,
#     Verschil geplande - behaalde winst. 'Aantal dagen' werd alleen gebruikt door Kalender[projectie] (niet in het rapport).
#   - Ratio's over een selectie (berekende marge verkoper, Delta omzet sales, ...) zijn al measures en blijven measures.

from pyspark.sql import functions as F

S = "lh_silver.silver."
SCHEMA = "lh_gold.projectstatus"
TARGET_TABLE = SCHEMA + ".dim_project"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

NUL_DATUMS = ("0001-01-01", "1753-01-01")


def deel(teller, noemer):
    """Deling zoals in de meeste DAX-formules bedoeld, maar null i.p.v. oneindig bij noemer 0 of null."""
    return F.when(noemer.isNull() | (noemer == 0), F.lit(None)).otherwise(teller / noemer)


def geen_datum(c):
    """True als de datum ontbreekt of een BC-nuldatum is (0001-01-01 / 1753-01-01)."""
    return F.col(c).isNull() | F.col(c).cast("date").isin(*[F.lit(d).cast("date") for d in NUL_DATUMS])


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


def is_trap_of_trede(c):
    """B15: 'trap' of 'trede' in de omschrijving en geen 'plaatsing' (hoofdletterongevoelig, zoals CONTAINSSTRING in DAX).
    Lege omschrijving -> False (CONTAINSSTRING op BLANK geeft FALSE, de regel telt dus mee)."""
    o = F.lower(F.coalesce(F.col(c), F.lit("")))
    return (o.contains("trap") | o.contains("trede")) & ~o.contains("plaatsing")


p = spark.read.table(S + "dim_project")
bp = spark.read.table(S + "fct_budgetpost")
pp = spark.read.table(S + "fct_projectpost")
ak = spark.read.table(S + "fct_aankoop")
kp = spark.read.table(S + "fct_klantenpost")

# Peildatum voor de TODAY()-kolommen (Spark rekent standaard in UTC)
peildatum = F.to_date(F.from_utc_timestamp(F.current_timestamp(), "Europe/Brussels"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# 1. Aggregaten per HOOFDPROJECT (budget-, project- en aankoopposten van het hoofdproject + zijn deelprojecten)
#    Origineel: CALCULATE(..., FILTER(ALL(<posten>), <posten>[Hoofdproject] = ProjectenNAV[Projectnummer])) en de M-helpers
#    'Budgetposten omzet (2)', 'Projectposten Omzet (2)', 'Budgetposten Uren', 'Projectposten Uren', 'Eerste datum project'.
#    De koppeling posten -> hoofdproject komt uit silver (dim_subproject_map via fct_budgetpost/fct_projectpost.hoofdproject).
# ---------------------------------------------------------------------------
code = F.col("bewakingscode")
plaatsing_code = code.isin("100", "300")

hp_budget = (bp.filter(F.col("hoofdproject").isNotNull())
    .groupBy(F.col("hoofdproject").alias("_hp"))
    .agg(
        # Budget = [Totaal bestelbon] = som(Gecorrigeerd Bedrag) op code 950 (= budgetsleutel x prijs, zie fct_budgetpost)
        F.sum(F.when(code == "950", F.col("gecorrigeerd_bedrag"))).alias("budget"),
        # B15: voorziene uren = som(budgetsleutel x kost) / 40 op 100/300, zonder trap/trede (tenzij plaatsing)
        (F.sum(F.when(plaatsing_code & ~is_trap_of_trede("omschrijving"), F.col("gecorrigeerd_bedrag"))) / 40)
            .alias("voorziene_uren"),
        # Aantal middellijsten = DISTINCTCOUNT(BudgetPosten[Projectnummer]) van de deelprojecten van dit hoofdproject
        F.countDistinct(F.when(F.col("deelproject") == F.lit(True), F.col("projectnummer"))).alias("aantal_middellijsten"),
    ))

usage = F.col("boekingssoort") == "Usage"
hp_posten = (pp.filter(F.col("hoofdproject").isNotNull())
    .groupBy(F.col("hoofdproject").alias("_hp2"))
    .agg(
        # [Totaal gefactureerd] = som(Totale Omzet) met boekingssoort Sale (Totale Omzet is in silver al x -1, zoals M)
        F.sum(F.when(F.col("boekingssoort") == "Sale", F.col("totale_omzet"))).alias("omzet_gefactureerd"),
        # [Totaal Kosten] = som(Totale Kosten) met boekingssoort Usage
        F.sum(F.when(usage, F.col("totale_kosten"))).alias("totaal_kosten_hoofdproject"),
        # B15: gepresteerde uren (alleen Usage):
        #   code 300 -> kost/40 zonder trap/trede (tenzij plaatsing); code 100 -> aantal als eenheid UUR, anders kost/40.
        #   DAX vergelijkt Eenheid hoofdletterongevoelig en een lege eenheid telt als <> "UUR".
        F.sum(F.when(usage & (code == "300") & ~is_trap_of_trede("omschrijving"), F.col("totale_kosten") / 40)
               .when(usage & (code == "100") & (F.upper(F.coalesce(F.col("eenheid"), F.lit(""))) == "UUR"), F.col("aantal"))
               .when(usage & (code == "100"), F.col("totale_kosten") / 40)).alias("gepresteerde_uren"),
        # M 'Eerste datum project': vroegste boekingsdatum op 100/300 (alle boekingssoorten) per hoofdproject
        F.min(F.when(plaatsing_code, F.col("boekingsdatum"))).cast("date").alias("_eerste_boeking"),
    ))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# 2. Aggregaten per EIGEN PROJECT (key = bedrijf-projectnummer)
#    Origineel: een measure in een berekende kolom (contexttransitie) filtert de posten via de relaties
#    ProjectPosten.JobKey / BudgetPosten.Key / AankoopPosten.JobKey -> ProjectenNAV.Key, dus alleen het eigen project.
# ---------------------------------------------------------------------------
eigen_posten = (pp.groupBy(F.col("job_key").alias("_k1"))
    .agg(
        F.sum(F.when(usage, F.col("totale_kosten"))).alias("_totaal_kosten_eigen"),                    # [Totaal Kosten]
        F.sum(F.when(usage & (code == "100"), F.col("totale_kosten"))).alias("_totaal_uren_eigen"),   # [Totaal Uren]
        F.sum(F.when(usage & (code == "300"), F.col("totale_kosten"))).alias("_onderaanneming_eigen"),# [Totaal Onderaanneming]
        F.sum(F.when(usage & plaatsing_code, F.col("totale_kosten"))).alias("_kosten_plaatsing_eigen"),
    ))

# AankoopPosten[Nog te factureren] = (Aantal - Aantal Gefactureerd) x Kostprijs als > 0, anders 0 (DAX-kolom)
eigen_aankoop = (ak
    .withColumn("_nog_te_factureren",
        F.when((F.col("aantal") - F.col("aantal_gefactureerd")) > 0,
               (F.col("aantal") - F.col("aantal_gefactureerd")) * F.col("kostprijs")).otherwise(F.lit(0.0)))
    .groupBy(F.col("job_key").alias("_k2"))
    .agg(F.sum(F.when(plaatsing_code, F.col("_nog_te_factureren"))).alias("_nog_te_factureren_plaatsing_eigen")))

# [Budget Kosten] op 100/300 = som(Gecorrigeerd Bedrag) (code <> 950, beperkt tot 100/300 door 'Voortgang % - Plaatsing')
eigen_budget = (bp.groupBy(F.col("key").alias("_k3"))
    .agg(F.sum(F.when(plaatsing_code, F.col("gecorrigeerd_bedrag"))).alias("_budget_kosten_plaatsing_eigen")))

# Openstaand saldo klant: som(Resterend bedrag) van de OPEN klantenposten van de klant van het project.
# Gecontroleerd op het origineel (cache 20/11): de DAX-kolom
#   CALCULATE(SUM(Klantenposten[Resterend bedrag]), FILTER(Klantenposten, ProjectenNAV[Klantnummer] = Klantenposten[Klantnummer]),
#             Klantenposten[Open] = TRUE(), ProjectenNAV[Deelproject] = FALSE())
# - geeft het saldo van de hele KLANT, herhaald op elk project van die klant (ook op deelprojecten: 39,0 mln op
#   hoofdprojecten + 55,8 mln op deelprojecten), omdat de tabelfilter FILTER(Klantenposten, ...) de contexttransitie op
#   het project opheft;
# - de filter Deelproject = FALSE() werkt via de relatie Klantenposten[Project] -> ProjectenNAV[Projectnummer]: hij sluit
#   de klantenposten van DEELPROJECTEN uit, niet de rij zelf. Posten zonder (bekend) project blijven meetellen
#   (BLANK = FALSE is waar in DAX). ProjectenNAV bevat alleen rapportprojecten (is_rapport_project).
deelproject_nrs = (p.filter(F.col("is_rapport_project") & (F.col("deelproject") == F.lit(True)))
    .select(F.col("projectnummer").alias("_deel_nr")).distinct())
saldo_klant = (kp.filter(F.col("open") == F.lit(True))
    .join(deelproject_nrs, F.col("project") == F.col("_deel_nr"), "left_anti")
    .groupBy(F.col("klantnummer").alias("_kl"))
    .agg(F.sum("resterend_bedrag").alias("_saldo_klant")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# 3. Samenvoegen en kolommen berekenen
# ---------------------------------------------------------------------------
g = (p
    .join(hp_budget, F.col("projectnummer") == F.col("_hp"), "left")
    .join(hp_posten, F.col("projectnummer") == F.col("_hp2"), "left")
    .join(eigen_posten, F.col("key") == F.col("_k1"), "left")
    .join(eigen_aankoop, F.col("key") == F.col("_k2"), "left")
    .join(eigen_budget, F.col("key") == F.col("_k3"), "left")
    .join(saldo_klant, F.col("klantnummer") == F.col("_kl"), "left")
    .withColumn("peildatum", peildatum))

niveau0 = F.coalesce(F.col("niveau") == 0, F.lit(False))
is_deel = F.coalesce(F.col("deelproject"), F.lit(False))
# Rij van een hoofdproject met posten (A2): alleen daar staan de aggregaten per hoofdproject
heeft_hp = F.col("_hp").isNotNull() | F.col("_hp2").isNotNull()

g = (g
    # --- Marges ------------------------------------------------------------------------------------------------
    # Marge NC = IF(Niveau=0, (gefactureerd - kosten) / gefactureerd van het hoofdproject, 0)
    .withColumn("marge_nc", F.when(niveau0, deel(F.col("omzet_gefactureerd") - F.coalesce(F.col("totaal_kosten_hoofdproject"), F.lit(0.0)),
                                                 F.col("omzet_gefactureerd")))
                             .otherwise(F.lit(0.0)))
    # Verschil Marge = IF(Niveau=0, Marge NC - Marge PL hoofdproject, 0); lege Marge PL telt als 0 (BLANK in DAX)
    .withColumn("verschil_marge", F.when(niveau0, F.col("marge_nc") - F.coalesce(F.col("marge_pl_hoofdproject"), F.lit(0.0)))
                                   .otherwise(F.lit(0.0)))
    # Nominale Marge PL = IF(Niveau=0, Budget x Marge PL hoofdproject, 0)
    .withColumn("nominale_marge_pl", F.when(niveau0, F.col("budget") * F.col("marge_pl_hoofdproject")).otherwise(F.lit(0.0)))
    # Nominale Marge uitvoering = Budget x Aangepaste Marge als die <> 0, anders Budget x Marge PL hoofdproject
    #   (B16: zonder de extra /100); alleen op Niveau 0, anders 0. Aangepaste marge 0 is in silver al null (M).
    .withColumn("nominale_marge_uitvoering",
        F.when(~niveau0, F.lit(0.0))
         .when(F.coalesce(F.col("aangepaste_marge") != 0, F.lit(False)), F.col("budget") * F.col("aangepaste_marge"))
         .otherwise(F.col("budget") * F.col("marge_pl_hoofdproject")))
    # Marge (B25, 26/11/2026): origineel DAX-kolom IF(Marge Projectleider <> 0, Marge Projectleider / 100,
    #   IF(Marge Verkoper <> 0, Marge Verkoper / 100, Marge[Waarde van Marge])). Twee aannames/afwijkingen:
    #   - M had beide marges al door 100 gedeeld; de extra /100 gaf 0,0035 i.p.v. 0,35 (gecontroleerd in het origineel).
    #     Hier zonder die tweede deling (zelfde fout als B16/B18).
    #   - Marge[Waarde van Marge] is de What-if-measure (SELECTEDVALUE(Marge[Marge], 0.33)). In een berekende kolom is er
    #     bij de refresh geen selectie, dus was dat altijd 0,33 (7.594 projecten in het origineel). Hier vast 0,33.
    .withColumn("marge",
        F.when(F.coalesce(F.col("marge_projectleider") != 0, F.lit(False)), F.col("marge_projectleider"))
         .when(F.coalesce(F.col("marge_verkoper") != 0, F.lit(False)), F.col("marge_verkoper"))
         .otherwise(F.lit(0.33)))
    # Nominale Marge sales = Omzet Sales x Marge Verkoper (eigen project)
    .withColumn("nominale_marge_sales", F.col("omzet_sales") * F.col("marge_verkoper"))
    # Delta orderentry/budget = Budget - Omzet Sales (BLANK telt als 0, beide leeg -> leeg)
    .withColumn("delta_orderentry_budget",
        F.when(F.col("budget").isNull() & F.col("omzet_sales").isNull(), F.lit(None))
         .otherwise(F.coalesce(F.col("budget"), F.lit(0.0)) - F.coalesce(F.col("omzet_sales"), F.lit(0.0))))
    # Te factureren = [Totaal Kosten] (eigen project) / (1 - Aangepaste Marge); lege aangepaste marge telt als 0
    .withColumn("te_factureren", deel(F.col("_totaal_kosten_eigen"), 1 - F.coalesce(F.col("aangepaste_marge"), F.lit(0.0))))

    # --- Backorder, uren, Optelling (M van Projecten / Projecten (4), B15 / A2) ---------------------------------
    # Backorder: Budget leeg -> 0; Omzet leeg -> Budget; Omzet > Budget -> 0; anders Budget - Omzet
    .withColumn("backorder",
        F.when(F.col("budget").isNull(), F.lit(0.0))
         .when(F.col("omzet_gefactureerd").isNull(), F.col("budget"))
         .when(F.col("omzet_gefactureerd") > F.col("budget"), F.lit(0.0))
         .otherwise(F.col("budget") - F.col("omzet_gefactureerd")))
    # Resterende uren: Voorziene leeg -> 0; Gepresteerde leeg -> Voorziene; Gepresteerde > Voorziene -> 0; anders verschil
    .withColumn("resterende_uren",
        F.when(F.col("voorziene_uren").isNull(), F.lit(0.0))
         .when(F.col("gepresteerde_uren").isNull(), F.col("voorziene_uren"))
         .when(F.col("gepresteerde_uren") > F.col("voorziene_uren"), F.lit(0.0))
         .otherwise(F.col("voorziene_uren") - F.col("gepresteerde_uren")))
    # Optelling = Backorder + Resterende uren (som van euro's en uren, zoals in M: alleen gebruikt als filter <> 0)
    .withColumn("optelling", F.col("backorder") + F.col("resterende_uren"))
    # Resterende dagen2 = 0 voor deelprojecten, anders max(voorziene - gepresteerde dagen, 0) van het hoofdproject
    .withColumn("resterende_dagen2", F.when(is_deel, F.lit(0.0)).when(heeft_hp, F.col("resterende_uren") / 8))
    # Niet ingeplande dagen (B17): voorziene dagen van hoofdprojecten zonder begin- of einddatum van het hoofdproject
    .withColumn("niet_ingeplande_dagen",
        F.when(heeft_hp & (geen_datum("begindatum_hoofdproject") | geen_datum("einddatum_hoofdproject")),
               F.col("voorziene_uren") / 8))

    # --- Datums (M van Projecten) ----------------------------------------------------------------------------
    # Datum Opstart = eerste boeking op 100/300 van het hoofdproject, anders Begindatum
    .withColumn("datum_opstart", F.coalesce(F.col("_eerste_boeking"), F.col("begindatum")))
    # Datum einddatum = Datum Commercieel Afgesloten (als niet leeg/1753), anders Einddatum (silver maakte 1753 al leeg)
    .withColumn("datum_einde", F.coalesce(F.col("datum_commercieel_afgesloten"), F.col("einddatum")))
    .withColumn("maand_opstart", F.trunc("datum_opstart", "month").cast("date"))
    .withColumn("maand_einde", F.trunc("datum_einde", "month").cast("date"))

    # --- Overige -----------------------------------------------------------------------------------------------
    # Openstaand saldo klant: op elke rij (ook deelprojecten), zie de toelichting bij saldo_klant hierboven
    .withColumn("openstaand_saldo_klant", F.col("_saldo_klant"))
    # Aandeel Eigen plaatsing % = Totaal Uren / (Totaal Uren + Totaal Onderaanneming) op het eigen project;
    #   0 als er geen uren zijn maar wel onderaanneming. Geen van beide -> leeg (DAX: BLANK/BLANK) -> categorie 'Geen'.
    .withColumn("aandeel_eigen_plaatsing_pct",
        F.when(F.coalesce(F.col("_totaal_uren_eigen"), F.lit(0.0)) == 0,
               F.when(F.coalesce(F.col("_onderaanneming_eigen"), F.lit(0.0)) != 0, F.lit(0.0)))
         .otherwise(deel(F.col("_totaal_uren_eigen"),
                         F.col("_totaal_uren_eigen") + F.coalesce(F.col("_onderaanneming_eigen"), F.lit(0.0)))))
    .withColumn("aandeel_eigen_plaatsing",
        F.when(F.col("aandeel_eigen_plaatsing_pct") > 0.9, "Volledig")
         .when(F.col("aandeel_eigen_plaatsing_pct") > 0.10, "Deels")
         .otherwise("Geen"))
    # Gestart: status <> '3. Order' -> status; anders '3.2 Order - Gestart' als [Voortgang % - Plaatsing] > 0, anders '3.1 ...'
    #   Voortgang % - Plaatsing = (kosten + nog te factureren aankoop) / budget kosten, alles op 100/300 van het eigen project;
    #   budget kosten 0 of leeg -> BLANK -> niet gestart.
    .withColumn("_voortgang_plaatsing",
        deel(F.coalesce(F.col("_kosten_plaatsing_eigen"), F.lit(0.0)) + F.coalesce(F.col("_nog_te_factureren_plaatsing_eigen"), F.lit(0.0)),
             F.col("_budget_kosten_plaatsing_eigen")))
    .withColumn("gestart",
        F.when(F.coalesce(F.col("status") != "3. Order", F.lit(True)), F.col("status"))
         .when(F.coalesce(F.col("_voortgang_plaatsing") > 0, F.lit(False)), "3.2 Order - Gestart")
         .otherwise("3.1 Order - Niet gestart"))

    # --- TODAY()-kolommen (peildatum) --------------------------------------------------------------------------
    # Resterende dagen = 0 voor deelprojecten of zonder begin-/einddatum; begint het project vóór de eerste dag van de
    #   huidige maand, dan Einddatum - eerste dag van de maand, anders Einddatum - Begindatum (kan negatief zijn, zoals DAX).
    .withColumn("resterende_dagen",
        F.when(is_deel | F.col("begindatum").isNull() | F.col("einddatum").isNull(), F.lit(0))
         .when(F.col("begindatum") < F.trunc(F.col("peildatum"), "month"),
               F.datediff("einddatum", F.trunc(F.col("peildatum"), "month")))
         .otherwise(F.datediff("einddatum", "begindatum")))
    .withColumn("resterende_aantal_dagen",
        F.when(F.col("resterende_dagen") < 3, "1. <3D")
         .when(F.col("resterende_dagen") < 10, "2. 3D - 10D")
         .when(F.col("resterende_dagen") < 30, "3. 10D - 30D")
         .otherwise("4. > 30D"))
    # Gepasseerde dagen: voorziene - gepresteerde dagen als de einddatum van het hoofdproject voorbij is (en niet 1753);
    #   negatief verschil -> 0. A2: op de rij van het hoofdproject, met de uren van het hele hoofdproject (het origineel
    #   nam in de tweede tak de uren van het eigen project, ook op deelprojecten).
    .withColumn("gepasseerde_dagen",
        F.when(~heeft_hp, F.lit(None))
         .when(F.coalesce(F.col("voorziene_uren"), F.lit(0.0)) - F.coalesce(F.col("gepresteerde_uren"), F.lit(0.0)) < 0, F.lit(0.0))
         .when(~geen_datum("einddatum_hoofdproject") & (F.col("einddatum_hoofdproject") < F.col("peildatum")),
               (F.coalesce(F.col("voorziene_uren"), F.lit(0.0)) - F.coalesce(F.col("gepresteerde_uren"), F.lit(0.0))) / 8))

    # --- Vlaggen Workload / Projectie: de silver-vlag + de M-filter 'Optelling <> 0' ------------------------------
    #   Projecten (Workload) filterde ook op Datum Opstart <> 1753; begindatum 1753 is al uitgesloten in de silver-vlag.
    .withColumn("is_workload_project", F.col("is_workload_project") & (F.col("optelling") != 0) & F.col("datum_opstart").isNotNull())
    .withColumn("is_projectie_project", F.col("is_projectie_project") & (F.col("optelling") != 0))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# 4. Bonus (vervangt de berekende kolommen van Bonusprojecten en de bonuskolommen van ProjectenNAV)
#    C1: de bonuskolommen staan in deze tabel; 'Bonusprojecten' = deze tabel met filter is_bonus_project (incl. INTERN).
#    C2: één set regels = die van Bonusprojecten (recentste versie), ook voor de bonusvelden die het rapport uit
#        ProjectenNAV haalde. ProjectenNAV rekende Bonus IPL = Bonus EPL / 3 (zonder uitzondering per persoon) en
#        Extra EPL zonder datumregel en zonder persoonsfactor; dat vervalt.
#    C3: namen, schijven en vaste waarden komen uit de referentietabellen van nb_statische_lijsten (ref_bonus_*);
#        namen en projecttypes worden hoofdletterongevoelig vergeleken na trim (zoals DAX).
#    B18: 'Nominale Marge PL' en 'Nominale Marge Verkoper' deelden in Bonusprojecten de marge nog eens door 100 (M had al
#        gedeeld), waardoor de measures 'Berekende marge PL2' / 'Berekende marge Verkoper2' ~0,33% toonden i.p.v. ~33%.
#        Hier zonder die deling: nominale_marge_pl (hierboven, = ProjectenNAV-formule) en nominale_marge_verkoper.
#    Niet overgenomen (niet gebruikt in het rapport): Staffel, Marge gecorrigeerd, Te gebruiken marge, Variabel loon Robbe
#        Calculator, Potentiële Bonus EPL/IPL. Staffel was bovendien kapot: marges als breuk (0,35) werden vergeleken met
#        33..47, waardoor 18.138 van de 18.205 projecten de minimumstaffel 0,2% kregen (origineel, 20/11).
#    De measures van Bonusprojecten (Totaal gefactureerd 2, Totaal Kosten 2, huidige marge 2, Marge Nominaal 2) rekenden
#        op 'ProjectPosten (2)' = dezelfde data als ProjectPosten; in het model worden het de gewone measures.
# ---------------------------------------------------------------------------
def sleutel(c):
    """Vergelijkingssleutel voor namen/types: hoofdletterongevoelig en zonder spaties rond (zoals DAX-vergelijking)."""
    return F.upper(F.trim(F.col(c)))


ref_persoon = spark.read.table(S + "ref_bonus_persoon").withColumn("_naam", sleutel("naam"))
ref_type = spark.read.table(S + "ref_bonus_projecttype").withColumn("_type", sleutel("project_type_hoofdproject"))
ref_bum = spark.read.table(S + "ref_bonus_bum").withColumn("_bum", sleutel("bum"))
schijven = spark.read.table(S + "ref_bonus_schijf").orderBy("volgorde").collect()
par = {r["naam"]: r["waarde"] for r in spark.read.table(S + "ref_bonus_parameter").collect()}
DATUM_NIEUWE_REGELING = par["datum_nieuwe_regeling"]
IPL_DELER_STANDAARD = float(par["ipl_deler_standaard"])
EXTRA_AANDEEL = float(par["extra_aandeel"])
CALCULATOR_PREFIX = par["calculator_prefix"].strip().upper()
CALCULATOR_AANDEEL_EPL = float(par["calculator_aandeel_epl"])

epl_ref = ref_persoon.select(F.col("_naam").alias("_epl_naam"), F.col("geen_bonus_epl").alias("_epl_geen_bonus"),
                             F.col("factor_epl").alias("_epl_factor"), F.col("geen_bum").alias("_epl_geen_bum"),
                             F.col("bum_voor_epl").alias("_epl_bum"))
ipl_ref = ref_persoon.select(F.col("_naam").alias("_ipl_naam"), F.col("ipl_deler").alias("_ipl_deler"),
                             F.col("ipl_deler_vanaf_jaar").alias("_ipl_vanaf_jaar"), F.col("geen_extra_ipl").alias("_ipl_geen_extra"))
type_ref = ref_type.select(F.col("_type").alias("_t_type"), F.col("geen_bum").alias("_type_geen_bum"), F.col("bum").alias("_type_bum"))

# Marge PL hoofdproject volgens Bonusprojecten: LOOKUPVALUE binnen Bonusprojecten (incl. INTERN), terwijl silver
# marge_pl_hoofdproject binnen ProjectenNAV (zonder INTERN) opzoekt. Verschil alleen voor rijen waarvan het hoofdproject
# INTERN is. Daarom voor de bonus een eigen Verschil Marge (zelfde Marge NC: ProjectPosten (2) = ProjectPosten).
mpl_bonus = g.filter("is_bonus_project").select(F.col("projectnummer").alias("_mplb_nr"),
                                                F.col("marge_projectleider").alias("_marge_pl_hp_bonus"))

g = (g
    .join(mpl_bonus, F.col("hoofdproject") == F.col("_mplb_nr"), "left")
    .join(epl_ref, sleutel("epl") == F.col("_epl_naam"), "left")
    .join(ipl_ref, sleutel("ipl") == F.col("_ipl_naam"), "left")
    .join(type_ref, sleutel("project_type_hoofdproject") == F.col("_t_type"), "left"))

# Verschil Marge (Bonusprojecten) = IF(Niveau=0, Marge NC - Marge PL hoofdproject, 0); lege Marge PL telt als 0
vm = (F.when(niveau0, F.col("marge_nc") - F.coalesce(F.col("_marge_pl_hp_bonus"), F.lit(0.0))).otherwise(F.lit(0.0)))
# Nieuwe regeling: Datum CA hoofdproject > 31/08/2024. Lege datum -> oude regeling (BLANK > datum is onwaar in DAX).
nieuw = F.coalesce(F.col("datum_ca_hoofdproject") >= F.lit(DATUM_NIEUWE_REGELING).cast("date"), F.lit(False))

# Bonuspercentage: eerste schijf met verschil_marge >= ondergrens (ref_bonus_schijf). Lege Verschil Marge (Marge NC leeg
# omdat er niets gefactureerd is) valt in de laagste schijf; de bonus wordt dan toch 0 of leeg (x leeg gefactureerd bedrag).
pct = None
for s_ in schijven:
    waarde = F.when(nieuw, F.lit(s_["pct_nieuw"])).otherwise(F.lit(s_["pct_oud"]))
    if s_["ondergrens"] is None:
        pct = waarde if pct is None else pct.otherwise(waarde)
    else:
        voorwaarde = vm >= F.lit(s_["ondergrens"])
        pct = F.when(voorwaarde, waarde) if pct is None else pct.when(voorwaarde, waarde)

factor_epl = F.coalesce(F.col("_epl_factor"), F.lit(1.0))

# Aannames bonus:
#   - De bonus rekent met het gefactureerde bedrag van het hoofdproject (omzet_gefactureerd), dat door A2 alleen op de rij
#     van het hoofdproject staat. Deelprojecten krijgen daardoor een lege bonus (of 0 bij een uitgesloten EPL), zoals in het
#     origineel (FILTER(ProjectPosten (2), [Hoofdproject] = [Projectnummer]) is leeg voor een deelproject).
#   - Lege bonus blijft leeg in Extra/IPL/BUM (BLANK-rekenen zoals DAX); Bonus BUM en Variabel loon zijn 0 als de regel
#     niet van toepassing is (zoals de IF(...; 0) in het origineel).
#   - Factor EPL (Ludovic Baekeland 0,5) wordt op Bonus EPL EN nog eens op Extra EPL toegepast: zo in het origineel,
#     niet beoordeeld of dat bedoeld is (speelt alleen bij Datum CA vóór 1/9/2024; nadien is Extra EPL 0).
#   - Geen afronding (het origineel rondde de bonus ook niet af).

g = (g
    .withColumn("verschil_marge_bonus", vm)
    # Bonus EPL = 0 voor uitgesloten EPL; anders schijfpercentage x [Totaal gefactureerd] van het hoofdproject
    #   (CALCULATE(..., FILTER(ALL(ProjectPosten (2)), [Hoofdproject] = [Projectnummer])) = omzet_gefactureerd, A2) x factor
    .withColumn("bonus_epl",
        F.when(F.coalesce(F.col("_epl_geen_bonus"), F.lit(False)), F.lit(0.0))
         .otherwise(pct * F.col("omzet_gefactureerd") * factor_epl))
    # Extra EPL = 0 in de nieuwe regeling; anders Bonus EPL / 1,2 x 0,2 als Verschil Marge >= 0, x factor EPL
    #   (de factor zit ook al in Bonus EPL: zo overgenomen uit het origineel)
    .withColumn("extra_epl",
        F.when(nieuw, F.lit(0.0))
         .when(F.coalesce(vm >= 0, F.lit(False)), F.col("bonus_epl") * EXTRA_AANDEEL)
         .otherwise(F.lit(0.0)) * factor_epl)
    # Bonus IPL = (Bonus EPL - Extra EPL) / ipl_deler voor de IPL met eigen deler vanaf het opgegeven jaar (Datum CA
    #   hoofdproject), anders Bonus EPL / 3
    .withColumn("bonus_ipl",
        F.when(F.col("_ipl_deler").isNotNull() & F.coalesce(F.year("datum_ca_hoofdproject") >= F.col("_ipl_vanaf_jaar"), F.lit(False)),
               (F.col("bonus_epl") - F.col("extra_epl")) / F.col("_ipl_deler"))
         .otherwise(F.col("bonus_epl") / IPL_DELER_STANDAARD))
    # Extra IPL = 0 in de nieuwe regeling of voor een IPL zonder extra; anders Bonus IPL / 1,2 x 0,2 als Verschil Marge >= 0
    .withColumn("extra_ipl",
        F.when(nieuw, F.lit(0.0))
         .when(F.coalesce(F.col("_ipl_geen_extra"), F.lit(False)), F.lit(0.0))
         .when(F.coalesce(vm >= 0, F.lit(False)), F.col("bonus_ipl") * EXTRA_AANDEEL)
         .otherwise(F.lit(0.0)))
    # BUM: voorrang zoals de IF-keten van het origineel (zie ref_bonus_projecttype); geen BUM = "" (zoals het origineel)
    .withColumn("bum",
        F.when(F.coalesce(F.col("_type_geen_bum"), F.lit(False)), F.lit(""))
         .when(F.coalesce(F.col("_epl_geen_bum"), F.lit(False)), F.lit(""))
         .when(F.col("_epl_bum").isNotNull(), F.col("_epl_bum"))
         .when(F.col("_type_bum").isNotNull(), F.col("_type_bum"))
         .otherwise(F.lit("")))
)
g = (g
    .join(ref_bum.select(F.col("_bum").alias("_b_bum"), F.col("aandeel").alias("_bum_aandeel")),
          sleutel("bum") == F.col("_b_bum"), "left")
    # Bonus BUM = Bonus EPL x aandeel van de BUM (ref_bonus_bum), anders 0
    .withColumn("bonus_bum", F.when(F.col("_bum_aandeel").isNotNull(), F.col("bonus_epl") * F.col("_bum_aandeel")).otherwise(F.lit(0.0)))
    # Variabel loon Robbe Calculator - Deel EPL = Bonus EPL / 2 als de calculatorcode met RN begint, anders 0
    .withColumn("variabel_loon_calculator_deel_epl",
        F.when(F.upper(F.substring(F.coalesce(F.col("calculator"), F.lit("")), 1, len(CALCULATOR_PREFIX))) == CALCULATOR_PREFIX,
               F.col("bonus_epl") * CALCULATOR_AANDEEL_EPL).otherwise(F.lit(0.0)))
    # Nominale Marge Verkoper = IF(Niveau=0, Omzet Sales x Marge Verkoper, 0) (B18: zonder extra /100;
    #   Marge Verkoper leeg = 0, zoals M van Bonusprojecten)
    .withColumn("nominale_marge_verkoper", F.when(niveau0, F.col("omzet_sales") * F.col("marge_verkoper")).otherwise(F.lit(0.0)))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 5. Wegschrijven
# A2: aggregaten per hoofdproject alleen op de rij van het hoofdproject. De join op projectnummer = hoofdproject zorgt daar
# al voor; voor deelprojecten blijven budget/omzet/uren leeg en worden backorder/resterende uren/optelling 0 (zoals M bij
# een ontbrekende join).

NIEUWE_KOLOMMEN = [
    "budget", "omzet_gefactureerd", "totaal_kosten_hoofdproject", "backorder", "marge",
    "marge_nc", "verschil_marge", "nominale_marge_pl", "nominale_marge_uitvoering", "nominale_marge_sales",
    "delta_orderentry_budget", "te_factureren",
    "voorziene_uren", "gepresteerde_uren", "resterende_uren", "optelling", "resterende_dagen2", "niet_ingeplande_dagen",
    "datum_opstart", "datum_einde", "maand_opstart", "maand_einde",
    "aantal_middellijsten", "openstaand_saldo_klant", "aandeel_eigen_plaatsing_pct", "aandeel_eigen_plaatsing", "gestart",
    "peildatum", "resterende_dagen", "resterende_aantal_dagen", "gepasseerde_dagen",
    # bonus (cel 4)
    "verschil_marge_bonus", "bonus_epl", "bonus_ipl", "extra_epl", "extra_ipl", "bum", "bonus_bum",
    "variabel_loon_calculator_deel_epl", "nominale_marge_verkoper",
]
out = zonder_datums_voor_1900(g.select(*p.columns, *NIEUWE_KOLOMMEN))   # B27, zie de functie hieronder

# Jaar- en maandkolommen voor het rapport (H2, 26/11/2026). Het originele model had automatische datumhiërarchieën
#   (Auto date/time, ±105 verborgen datumtabellen); Direct Lake ondersteunt die niet. Slicers en grafieken op
#   'Datum CA Hoofdproject', 'Begindatum Hoofdproject' en 'Datum Opstart' gebruikten de niveaus Jaar en Maand.
#   Maandnaam in het Nederlands, kleine letters (zoals de automatische hiërarchie met cultuur nl-NL), met een maandnummer
#   om op te sorteren. Berekend NA B27, dus lege datums geven een leeg jaar/maand.
MAANDEN_NL = ["januari", "februari", "maart", "april", "mei", "juni", "juli", "augustus", "september", "oktober",
              "november", "december"]
maandnaam = lambda c: F.element_at(F.array(*[F.lit(m) for m in MAANDEN_NL]), F.month(c))
out = (out
    .withColumn("jaar_ca_hoofdproject", F.year("datum_ca_hoofdproject"))
    .withColumn("maandnr_ca_hoofdproject", F.month("datum_ca_hoofdproject"))
    .withColumn("maand_ca_hoofdproject", maandnaam("datum_ca_hoofdproject"))
    .withColumn("jaar_begindatum_hoofdproject", F.year("begindatum_hoofdproject"))
    .withColumn("jaar_opstart", F.year("datum_opstart"))
    .withColumn("maandnr_opstart", F.month("datum_opstart"))
    .withColumn("maandnaam_opstart", maandnaam("datum_opstart")))

(out.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# dim_bonusproject (beslissingen F2 en G4, 26/11/2026): de rijen van dim_project met is_bonus_project, als aparte fysieke
#   tabel voor de bonuspagina's van het rapport (origineel: tabel 'Bonusprojecten'). Waarom een aparte tabel: in het
#   semantisch model krijgt Bonusprojecten een eigen beveiligingsfilter (bereik 'bonus'), en een SQL-view zou Direct Lake
#   laten terugvallen op DirectQuery. Geen eigen logica: zelfde kolommen en waarden als dim_project.
(spark.read.table(TARGET_TABLE).filter("is_bonus_project")
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SCHEMA + ".dim_bonusproject"))

# dim_rapportproject (G1, 26/11/2026): de rijen van dim_project met is_rapport_project = de tabel 'ProjectenNAV' van het
#   origineel (zonder MARKETING / R EN D / SAMPLE / INTERN). Het semantisch model houdt de originele tabelnaam ProjectenNAV,
#   zodat de 265 visuals en de measures op die tabel dezelfde rijen zien als vroeger. Geen eigen logica.
(spark.read.table(TARGET_TABLE).filter("is_rapport_project")
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SCHEMA + ".dim_rapportproject"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle
res = spark.read.table(TARGET_TABLE)
n = res.count()
print("silver dim_project:        ", p.count())
print("gold dim_project:          ", n)
print("gold dim_bonusproject:     ", spark.read.table(SCHEMA + ".dim_bonusproject").count(), "(= is_bonus_project)")
print("gold dim_rapportproject:   ", spark.read.table(SCHEMA + ".dim_rapportproject").count(), "(= is_rapport_project)")
print("  dubbele key (verwacht 0):", n - res.select("key").distinct().count())
for v in ("is_rapport_project", "is_workload_project", "is_projectie_project"):
    print(f"  {v:24s}", res.filter(F.col(v)).count())
r = res.filter("is_rapport_project")
r.select(*[F.round(F.sum(c), 2).alias(c) for c in ("budget", "omzet_gefactureerd", "voorziene_uren", "gepresteerde_uren",
                                                   "resterende_uren", "nominale_marge_pl", "openstaand_saldo_klant")]).show(vertical=True)
r.groupBy("gestart").count().orderBy("gestart").show(truncate=False)
r.groupBy("aandeel_eigen_plaatsing").count().orderBy("aandeel_eigen_plaatsing").show(truncate=False)
print("bonus binnen is_bonus_project per jaar Datum CA hoofdproject:")
(res.filter("is_bonus_project").groupBy(F.year("datum_ca_hoofdproject").alias("jaar_ca"))
    .agg(*[F.round(F.sum(c), 0).alias(c) for c in ("bonus_epl", "bonus_ipl", "extra_epl", "extra_ipl", "bonus_bum")])
    .orderBy("jaar_ca").show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
