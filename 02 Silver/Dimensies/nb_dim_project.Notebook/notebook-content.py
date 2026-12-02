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

# Fabric notebook (PySpark): Bronze/Silver -> Silver voor de projectdimensie 'dim_project'.
# Vervangt de 4 projecttabellen van het model (ProjectenNAV, Bonusprojecten, Projecten, Projecten (4)) door één tabel
# met één rij per BC-project (hoofd- én deelprojecten), zonder filter op projecttype; vlaggen geven de varianten aan:
#   is_rapport_project   = filter van ProjectenNAV   (geen MARKETING / R EN D / SAMPLE / INTERN)
#   is_bonus_project     = filter van Bonusprojecten (geen MARKETING / R EN D / SAMPLE)
#   is_workload_project  = filter van Projecten      (hoofdproject, geen garantie, hoofdprojecttype niet intern/marketing/
#                          R EN D/sample, begin-/einddatum niet 1753). De filter 'Optelling <> 0' en 'Datum Opstart'
#                          steunen op aggregaten en volgen in gold (agg_hoofdproject).
#   is_projectie_project = filter van Projecten (4)  (niet Completed, hoofdproject, niet 9-COMM. AFGESLOTEN, data niet 1753);
#                          'Optelling <> 0' volgt in gold.
#
# Bronnen: lh_bronze.bronze.cmfrtWDSJobExtended, lh_bronze.bronze.cmfrtAPIJobPlanningLinesCalcExt (helper 'Afwerking te
#          bepalen'); lh_silver.silver.dim_hoofdproject, dim_contact, dim_resource, dim_aantal_projecten_kbg,
#          ref_postcode_provincie
# Doel   : lh_silver.silver.dim_project
# Runvolgorde: na nb_dim_subproject_map, nb_contacten, nb_dim_resource, nb_dim_aantal_projecten_kbg, nb_statische_lijsten
#
# Logica uit M (Power Query) wordt exact nagebouwd (M vergelijkt tekst hoofdlettergevoelig), behalve de beslissingen:
#   B6: 'Extra status' 12-VERLOREN hoofdletterongevoelig -> status '5. Verloren' (in BC staat het in hoofdletters)
#   B14: Combinatie leest Binnenwerk/Buitenwerk hoofdletterongevoelig
#   B7: verkoper_key = bedrijf-verkoper (het origineel verwees naar de niet-bestaande kolom 'Verkopercode')
# Logica uit DAX (berekende kolommen) vergelijkt tekst hoofdletterongevoelig en behandelt "" gelijk aan BLANK, zoals DAX.
#   B13 (nieuw): 'Email PL' zocht de EPL op in Resources[Name] (= bedrijfsnaam) en was daardoor altijd leeg;
#                hier de bedoelde koppeling op Resource Naam.
# Overige aannames (gecontroleerd tegen het origineel op 25/11/2026):
#   - Getallen uit BC-tekstvelden (Marge Verkoper, Marge Projectleider) staan met een decimale komma ("38,75"); M zette
#     ze om met de Nederlandse landinstelling. Zie num(): komma = decimaalteken, punt = duizendtal; zonder komma is de
#     punt het decimaalteken. (Een gewone try_cast maakte 2/3 van de marges leeg.)
#   - Resources: rijen zonder naam koppelen niet aan een lege EPL (in het origineel waren die namen null); bij een dubbele
#     resourcenaam wint de rij met de meeste ingevulde velden; een lege e-mail wordt null (zie de cel met 'resource').
#   - Na deze aanpassingen: Combinatie 'Ja' 137 en de verdelingen Status H / Te controleren / Werfprovincie zoals het
#     origineel; verschillen alleen door B6/B14 en door data die sinds de laatste refresh van het origineel wijzigde.
# Niet in silver (volgen in gold of het semantisch model): Budget, Marge NC, nominale marges, uren, bonus, Plaatsing-
#   kolommen, TODAY()-kolommen, ranking, en 'Marge' (steunt op de What-if-parameter 'Marge').

from pyspark.sql import Window
from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"  # M: parameter Bedrijf
B = "lh_bronze.bronze."
S = "lh_silver.silver."
TARGET_TABLE = S + "dim_project"

NUL_DATUMS = ("0001-01-01", "1753-01-01")


def zonder_nul_datum(c):
    # M: Table.ReplaceValue(#date(1,1,1) / #datetime(1753,1,1) -> null)
    d = F.col(c).cast("date")
    return F.when(d.isin(*[F.lit(x).cast("date") for x in NUL_DATUMS]), F.lit(None).cast("date")).otherwise(d)


def is_1753(c):
    return F.coalesce(F.col(c).cast("date") == F.lit("1753-01-01").cast("date"), F.lit(False))


def niet_in(c, waarden):
    # M: [x] <> "A" and [x] <> "B" ...; null is daar 'verschillend', dus coalesce naar ""
    return ~F.coalesce(F.col(c), F.lit("")).isin(*waarden)


# DAX-vergelijkingen: hoofdletterongevoelig, BLANK = ""
def dax_tekst(c):
    return F.upper(F.coalesce(F.col(c).cast("string"), F.lit("")))


def dax_gelijk(c, waarde):
    return dax_tekst(c) == waarde.upper()


def dax_in(c, waarden):
    return dax_tekst(c).isin(*[w.upper() for w in waarden])


def dax_leeg(c):
    return F.trim(dax_tekst(c)) == ""


def num(c):
    # Getal uit een BC-veld. De custom fields (bv. Marge Verkoper "38,75") staan als tekst met een DECIMALE KOMMA;
    # M zette ze om met de Nederlandse landinstelling. Een gewone try_cast maakte er null van (fout ontdekt op 25/11/2026:
    # 2/3 van de marges ontbrak). Aanname: bevat de tekst een komma, dan is die het decimaalteken en is een punt een
    # duizendtalscheiding ("1.234,5" -> 1234.5); zonder komma is een punt het decimaalteken (API-getallen zoals "35.000000").
    t = F.trim(F.col(c).cast("string"))
    t = F.when(t.contains(","), F.regexp_replace(F.regexp_replace(t, r"\.", ""), ",", ".")).otherwise(t)
    return t.try_cast("double")


# ---------------------------------------------------------------------------
# 1. Basis: cmfrtWDSJobExtended (M: SelectColumns + RenameColumns)
# ---------------------------------------------------------------------------
src = spark.read.table(B + "cmfrtWDSJobExtended")
p = src.select(
    F.col("no").cast("string").alias("projectnummer"),
    F.col("description").alias("omschrijving"),
    F.col("description2").alias("omschrijving_2"),
    F.col("creationDate").cast("date").alias("creatiedatum"),
    F.col("startingDate").cast("date").alias("begindatum_bron"),
    F.col("endingDate").cast("date").alias("einddatum_bron"),
    F.col("status").alias("status_en"),
    F.col("personResponsible").alias("ipl"),
    F.col("globalDimension1Code").alias("klantgroep"),
    F.col("globalDimension2Code").alias("productgroep"),
    F.col("sellToCustomerNo").alias("klantnummer"),
    F.col("sellToCustomerName").alias("klant"),
    F.col("sellToContactNo").alias("contactnummer"),
    F.col("shipToAddress").alias("werf_adres"),
    F.col("shipToCity").alias("werf_stad"),
    F.col("shipToContact").alias("werf_contact"),
    F.col("shipToPostCode").alias("werf_postcode"),
    F.col("shipToCountryRegionCode").alias("werf_land"),
    F.col("yourReference").alias("referentie_klant"),
    F.col("cmfrtBAProjectLeaderName").alias("epl"),
    F.col("cmfrtJOVATBusPostGroup").alias("btw_bedrijfsboekingsgroep"),
    F.col("cmfrtJOMainJobNo").cast("string").alias("hoofdproject"),
    F.col("cmfrtJOSubjob").cast("boolean").alias("deelproject"),
    F.expr("try_cast(cmfrtJOJobLevel as int)").alias("niveau"),
    F.col("cmfrtJOProjectType").alias("project_type"),
    F.col("cmfrtBACustomField1").alias("calculator"),
    num("cmfrtBACustomField2").alias("_marge_verkoper"),
    F.col("cmfrtBACustomField3").alias("overdracht"),
    F.col("cmfrtBACustomField5").alias("werfdoek"),
    F.col("cmfrtBACustomField6").alias("herstelling"),
    F.col("cmfrtBACustomField7").alias("werfbezoek_nodig_vanaf"),
    F.col("cmfrtBACustomField8").alias("facturatiemethode"),
    num("cmfrtBACustomField9").alias("_marge_projectleider"),
    F.col("cmfrtBACustomField10").alias("verrekening_meerwaarde"),
    F.col("cmfrtBACustomField12").alias("extra_status"),
    F.col("cmfrtBACustomField15").alias("leidraad_kbg"),
    F.col("cmfrtWDSClosingDate").cast("date").alias("_datum_commercieel_afgesloten"),
    F.col("cmfrtWDSCustomerSupport").alias("klantenbegeleider"),
    F.col("cmfrtWDSGuarantee").alias("bankwaarborg"),
    num("cmfrtWDSMargin").alias("_aangepaste_marge"),
    F.col("cmfrtWDSMarginRemarks").alias("opmerkingen_marge"),
    F.col("cmfrtWDSMarginRemarksPL").alias("opmerkingen_marge_pl"),
    num("cmfrtWDSMarginwithoutcommiss").alias("marge_zonder_comissie"),
    num("cmfrtWDSOrderentrySales").alias("omzet_sales"),
    F.col("cmfrtWDSSalesPersonCode").alias("verkoper"),
).filter(F.col("projectnummer").isNotNull())   # M: [Projectnummer] <> null

p = (p
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("key", F.concat_ws("-", "bedrijf", "projectnummer"))
    .withColumn("main_key", F.concat_ws("-", "bedrijf", "hoofdproject"))
    .withColumn("contact_key", F.concat_ws("-", "bedrijf", "contactnummer"))
    .withColumn("verkoper_key", F.concat_ws("-", "bedrijf", "verkoper"))   # B7
    # M: Aangepaste Marge 0 -> null, daarna / 100; Marge Verkoper / 100 en null -> 0; Marge Projectleider / 100
    .withColumn("aangepaste_marge", F.when(F.col("_aangepaste_marge") == 0, F.lit(None)).otherwise(F.col("_aangepaste_marge") / 100))
    .withColumn("marge_verkoper", F.coalesce(F.col("_marge_verkoper") / 100, F.lit(0.0)))
    .withColumn("marge_projectleider", F.col("_marge_projectleider") / 100)
    # M: datums 01/01/0001 en 01/01/1753 -> null
    .withColumn("begindatum", zonder_nul_datum("begindatum_bron"))
    .withColumn("einddatum", zonder_nul_datum("einddatum_bron"))
    .withColumn("datum_commercieel_afgesloten", zonder_nul_datum("_datum_commercieel_afgesloten"))
)

# M: Status (B6: 12-VERLOREN hoofdletterongevoelig) en Projectstatus (= Extra status in kleine letters, anders Status)
status_kaal = (F.when(F.upper(F.trim(F.col("extra_status"))) == "12-VERLOREN", "Verloren")
                .when(F.col("status_en") == "Completed", "Afgesloten")
                .when(F.col("status_en") == "Open", "Order")
                .when(F.col("status_en") == "Planning", "Prijsaanvraag")
                .otherwise("Offerte"))
NUMMERS = {"Prijsaanvraag": "1. Prijsaanvraag", "Offerte": "2. Offerte", "Order": "3. Order",
           "Afgesloten": "4. Afgesloten", "Verloren": "5. Verloren"}
p = (p
    .withColumn("_status_kaal", status_kaal)
    .withColumn("status", F.element_at(F.create_map(*[F.lit(x) for kv in NUMMERS.items() for x in kv]), F.col("_status_kaal")))
    .withColumn("projectstatus", F.when(F.col("extra_status") == "", F.col("_status_kaal")).otherwise(F.lower("extra_status")))
    # M: Mail EPL = voornaam.achternaam@woodstoxx.be (Text.BeforeDelimiter / Text.AfterDelimiter op de eerste spatie)
    .withColumn("mail_epl", F.when(F.col("epl").isNotNull(), F.concat(
        F.substring_index("epl", " ", 1), F.lit("."),
        F.when(F.instr("epl", " ") > 0, F.expr("substring(epl, instr(epl, ' ') + 1)")).otherwise(F.lit("")),
        F.lit("@woodstoxx.be"))))
    .withColumn("spurl", F.concat(F.lit("https://woodstoxx.sharepoint.com/sites/"), F.col("projectnummer")))
)

# ---------------------------------------------------------------------------
# 2. Joins (M: Job - Hoofdprojecten, Contacten, Afwerking te bepalen, Resources, Aantal projecten KBG)
# ---------------------------------------------------------------------------
hoofd = spark.read.table(S + "dim_hoofdproject").select(
    F.col("key").alias("_h_key"),
    "omschrijving_hoofdproject", "begindatum_hoofdproject", "einddatum_hoofdproject", "status_hoofdproject",
    "klant_hoofdproject", "contact_hoofdproject", "project_type_hoofdproject", "commentaar_vp",
    "herstelling_hoofdproject", "extra_status_hoofdproject", "nacalculatie_ok",
    zonder_nul_datum("datum_ca_hoofdproject").alias("datum_ca_hoofdproject"),   # M: 1753 -> null
    "aangepaste_marge_hoofdproject",
)
contact = spark.read.table(S + "dim_contact").select(
    F.col("ContactKey").alias("_c_key"),
    F.col("address").alias("contact_adres"), F.col("city").alias("contact_stad"), F.col("postCode").alias("contact_postcode"))
afwerking = (spark.read.table(B + "cmfrtAPIJobPlanningLinesCalcExt")
    .filter(F.col("cmfrtJONo") == "AFWTEBEPALEN")
    .select(F.col("cmfrtJOJobNo").cast("string").alias("_a_project")).distinct()
    .withColumn("afwerking_te_bepalen", F.lit("AFWTEBEPALEN")))
# Resources: rijen zonder naam tellen niet mee (in het origineel waren die null en koppelden ze niet aan een lege EPL).
# Komt een naam meermaals voor (bv. Alexander Reynaert), dan wint de rij met de meeste ingevulde velden.
# Lege e-mail -> null.
def gevuld(c):
    return F.when(F.trim(F.coalesce(F.col(c), F.lit(""))) != "", 1).otherwise(0)

resource = (spark.read.table(S + "dim_resource")
    .filter(F.trim(F.coalesce(F.col("resource_naam"), F.lit(""))) != "")
    .withColumn("_score", gevuld("e_mail") + gevuld("binnenwerk") + gevuld("buitenwerk"))
    .withColumn("_rn", F.row_number().over(Window.partitionBy("resource_naam").orderBy(F.desc("_score"), "resource_key")))
    .filter("_rn = 1")
    .select(F.col("resource_naam").alias("_r_naam"), "binnenwerk", "buitenwerk",
            F.when(F.trim("e_mail") != "", F.col("e_mail")).alias("email_pl")))
kbg = spark.read.table(S + "dim_aantal_projecten_kbg").select(
    F.col("hoofdproject").alias("_k_hoofdproject"), F.col("aantal_subprojecten"))
provincie_map = {r["prefix"]: r["provincie"] for r in spark.read.table(S + "ref_postcode_provincie").collect()}
prov_expr = F.create_map(*[F.lit(x) for kv in provincie_map.items() for x in kv])

p = (p
    .join(hoofd, p["main_key"] == hoofd["_h_key"], "left").drop("_h_key")
    .join(contact, F.col("contact_key") == F.col("_c_key"), "left").drop("_c_key")
    .join(afwerking, F.col("projectnummer") == F.col("_a_project"), "left").drop("_a_project")
    .join(resource, F.col("epl") == F.col("_r_naam"), "left").drop("_r_naam")
    .dropDuplicates(["key"])   # M: Table.Distinct op Key
    .join(kbg, F.col("projectnummer") == F.col("_k_hoofdproject"), "left").drop("_k_hoofdproject")
)

# M: Werf Provincie (opzoektabel i.p.v. IF-keten): land leeg -> "", land <> BE -> land, anders op postcodeprefix
p = p.withColumn("werf_provincie",
    F.when(F.col("werf_land").isNull(), F.lit(None))
     .when(F.col("werf_land") == "", F.lit(""))
     .when(F.col("werf_land") != "BE", F.col("werf_land"))
     .otherwise(F.coalesce(F.element_at(prov_expr, F.substring("werf_postcode", 1, 2)),
                           F.element_at(prov_expr, F.substring("werf_postcode", 1, 1)), F.lit(""))))

# M: Combinatie (Binnenwerk/Buitenwerk van de EPL x projecttype)
# B14: Binnenwerk/Buitenwerk hoofdletterongevoelig (in BC staan ook "Ja", "ja"); projecttype zoals M.
binnen_ja = F.upper(F.trim("binnenwerk")) == "JA"
buiten_ja = F.upper(F.trim("buitenwerk")) == "JA"
p = p.withColumn("combinatie",
    F.when(binnen_ja & buiten_ja, "Nee")
     .when(F.col("project_type").isin("INTERN", "", "SAMPLE", "MARKETING", "R EN D"), "Nee")
     .when(binnen_ja & ~F.col("project_type").contains("P"), "Ja")
     .when(buiten_ja & F.col("project_type").contains("P"), "Ja")
     .otherwise("Nee"))

# ---------------------------------------------------------------------------
# 3. Vlaggen i.p.v. de 4 projecttabellen
# ---------------------------------------------------------------------------
p = (p
    .withColumn("is_rapport_project", niet_in("project_type", ["MARKETING", "R EN D", "SAMPLE", "INTERN"]))
    .withColumn("is_bonus_project", niet_in("project_type", ["MARKETING", "R EN D", "SAMPLE"]))
    .withColumn("is_workload_project",
        (F.col("deelproject") == F.lit(False))
        & niet_in("herstelling", ["JA - GARANTIE LEV", "JA - GARANTIE WXX"])
        & niet_in("project_type_hoofdproject", ["INTERN", "MARKETING", "R EN D", "SAMPLE"])
        & ~is_1753("begindatum_bron") & ~is_1753("einddatum_bron"))
    .withColumn("is_projectie_project",
        niet_in("status_en", ["Completed"]) & (F.col("deelproject") == F.lit(False))
        & niet_in("extra_status", ["9-COMM. AFGESLOTEN"])
        & ~is_1753("begindatum_bron") & ~is_1753("einddatum_bron"))
)
for v in ("is_workload_project", "is_projectie_project"):
    p = p.withColumn(v, F.coalesce(F.col(v), F.lit(False)))

# ---------------------------------------------------------------------------
# 4. Berekende DAX-kolommen met rijlogica (hoofdletterongevoelig, BLANK = "")
# ---------------------------------------------------------------------------
# Marge PL hoofdproject = LOOKUPVALUE(Marge Projectleider) van het hoofdproject binnen ProjectenNAV (= is_rapport_project)
marge_pl_h = p.filter("is_rapport_project").select(
    F.col("projectnummer").alias("_mph_nr"), F.col("marge_projectleider").alias("marge_pl_hoofdproject"))
p = p.join(marge_pl_h, F.col("hoofdproject") == F.col("_mph_nr"), "left").drop("_mph_nr")

deel = F.coalesce(F.col("deelproject"), F.lit(False))
te_controleren = (
    F.when(dax_gelijk("status_hoofdproject", "Completed"), "Nee")
     .when(deel & dax_gelijk("extra_status", "10-ONVOLLEDIG"), "Onvolledig")
     .when(deel, "Nee")
     .when(dax_gelijk("leidraad_kbg", "LEIDRAAD KBG NOK"), "Leidraad KBG NOK")
     .when(dax_gelijk("overdracht", "PRIOR"), "Prior")
     .when(dax_gelijk("extra_status", "10-ONVOLLEDIG"), "Onvolledig")
     .when(dax_gelijk("extra_status", "11-ESCALEER"), "Escaleer")
     .when(dax_gelijk("extra_status", "1-ONVERKOCHT"), "Onverkocht")
     .when(F.substring(dax_tekst("herstelling"), 1, 2) == "JA", "Nee")
     .when(dax_in("klant", ["Woodstoxx", "", "Unicus", "Belgiqa United"]), "Nee")
     .when(dax_in("extra_status", ["9B - VOORLOPIGE OPLE", "9-COMM. AFGESLOTEN"]), "Nee")
     .when(F.coalesce(F.year("begindatum") == 1753, F.lit(False)), "Begindatum")   # zoals DAX: 1753 is in M al leeg gemaakt
     .when(dax_gelijk("afwerking_te_bepalen", "AFWTEBEPALEN"), "Afwerking te bepalen")
     .when(dax_in("bankwaarborg", ["1b. Contract te ontvangen", "2a. Aanvraag info klant"]), "Bankwaarborg")
     .when(dax_leeg("verkoper"), "Verkoper")
     .otherwise("Nee"))

p = (p
    .withColumn("marge_sales", F.when(F.col("marge_verkoper") == 0, F.lit(0.33)).otherwise(F.col("marge_verkoper")))
    .withColumn("status_h",
        F.when(dax_gelijk("extra_status_hoofdproject", "12-VERLOREN"), "Verloren")
         .when(dax_gelijk("status_hoofdproject", "Completed"), "Afgesloten")
         .when(dax_gelijk("status_hoofdproject", "Open"), "Order")
         .when(dax_gelijk("status_hoofdproject", "Planning"), "Prijsaanvraag")
         .when(dax_gelijk("status_hoofdproject", "Quote"), "Offerte")
         .otherwise(""))
    .withColumn("looptijd", F.datediff("einddatum_hoofdproject", "begindatum_hoofdproject"))
    .withColumn("projectencategorie",
        F.when(dax_gelijk("extra_status_hoofdproject", "12-VERLOREN"), F.lit("12-VERLOREN"))
         .otherwise(F.col("herstelling_hoofdproject")))
    .withColumn("te_controleren", te_controleren)
)
p = (p
    .withColumn("kleur_onvolledig", dax_in("te_controleren", ["Onvolledig", "Onverkocht", "Escaleer"]).cast("int"))
    .withColumn("kleur_overdracht", dax_gelijk("te_controleren", "PRIOR").cast("int"))
    .withColumn("kleur_contacteren", (dax_gelijk("te_controleren", "Contacteren") | dax_leeg("werfbezoek_nodig_vanaf")).cast("int"))
    .withColumn("kleur_begindatum", (dax_gelijk("te_controleren", "Begindatum") | F.col("begindatum").isNull()).cast("int"))
    .withColumn("kleur_afwerking_te_bepalen", dax_gelijk("afwerking_te_bepalen", "AFWTEBEPALEN").cast("int"))
    .withColumn("kleur_bankwaarborg", (dax_gelijk("te_controleren", "Bankwaarborg")
                                       | dax_gelijk("bankwaarborg", "1b. Contract te ontvangen")).cast("int"))
    .withColumn("kleur_ipl", dax_leeg("ipl").cast("int"))
    .withColumn("kleur_verkoper", dax_leeg("verkoper").cast("int"))
    .withColumn("kleur_leidraad", dax_gelijk("leidraad_kbg", "LEIDRAAD KBG NOK").cast("int"))
)

KOLOMMEN = [
    # identificatie
    "bedrijf", "key", "projectnummer", "hoofdproject", "main_key", "deelproject", "niveau", "project_type",
    "omschrijving", "omschrijving_2",
    # vlaggen
    "is_rapport_project", "is_bonus_project", "is_workload_project", "is_projectie_project",
    # status
    "status", "projectstatus", "status_en", "extra_status", "status_h", "te_controleren",
    # data
    "creatiedatum", "begindatum", "einddatum", "datum_commercieel_afgesloten", "looptijd",
    # klant en werf
    "klantnummer", "klant", "contactnummer", "contact_key", "contact_adres", "contact_stad", "contact_postcode",
    "klantgroep", "productgroep", "referentie_klant", "werf_adres", "werf_stad", "werf_postcode", "werf_land",
    "werf_provincie", "werf_contact",
    # commercieel
    "verkoper", "verkoper_key", "calculator", "omzet_sales", "aangepaste_marge", "marge_verkoper", "marge_sales",
    "marge_projectleider", "marge_pl_hoofdproject", "marge_zonder_comissie", "opmerkingen_marge", "opmerkingen_marge_pl",
    "bankwaarborg", "facturatiemethode", "verrekening_meerwaarde", "btw_bedrijfsboekingsgroep",
    # projectleiding
    "ipl", "epl", "mail_epl", "email_pl", "klantenbegeleider", "binnenwerk", "buitenwerk", "combinatie",
    # uitvoering
    "herstelling", "overdracht", "werfdoek", "werfbezoek_nodig_vanaf", "leidraad_kbg", "afwerking_te_bepalen",
    "aantal_subprojecten", "spurl",
    # hoofdproject
    "omschrijving_hoofdproject", "begindatum_hoofdproject", "einddatum_hoofdproject", "status_hoofdproject",
    "klant_hoofdproject", "contact_hoofdproject", "project_type_hoofdproject", "commentaar_vp",
    "herstelling_hoofdproject", "extra_status_hoofdproject", "nacalculatie_ok", "datum_ca_hoofdproject",
    "aangepaste_marge_hoofdproject", "projectencategorie",
    # kleurvlaggen
    "kleur_onvolledig", "kleur_overdracht", "kleur_contacteren", "kleur_begindatum", "kleur_afwerking_te_bepalen",
    "kleur_bankwaarborg", "kleur_ipl", "kleur_verkoper", "kleur_leidraad",
    # brondatums (nodig voor de vlaggen en voor gold)
    "begindatum_bron", "einddatum_bron",
]
silver = p.select(*KOLOMMEN)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle
out = spark.read.table(TARGET_TABLE)
n = out.count()
print("bron cmfrtWDSJobExtended:  ", src.count())
print("dim_project:               ", n)
print("  dubbele key (verwacht 0):", n - out.select("key").distinct().count())
for v in ("is_rapport_project", "is_bonus_project", "is_workload_project", "is_projectie_project"):
    print(f"  {v:24s}", out.filter(F.col(v)).count())
print("status binnen is_rapport_project:")
out.filter("is_rapport_project").groupBy("status").count().orderBy("status").show(truncate=False)
print("te_controleren binnen is_rapport_project:")
out.filter("is_rapport_project").groupBy("te_controleren").count().orderBy(F.desc("count")).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
