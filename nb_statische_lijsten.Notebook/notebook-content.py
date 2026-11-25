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

# Fabric notebook (PySpark): statische lijsten ('Enter data' / Table.FromRows) -> Silver.
# Doel : pagina_beveiliging, projectie_v2_index, ref_postcode_provincie,
#        ref_bonus_persoon, ref_bonus_projecttype, ref_bonus_bum, ref_bonus_schijf, ref_bonus_parameter (C3)
#
# Mapping modelnaam -> deltakolom
#   Pagina Beveiliging: Pagina -> pagina, Tonen -> tonen
#   Projectie v2     : Index -> index, Jaar -> jaar, Maandnr -> maandnr, Maand -> maand
#
# DAX-kolommen die nog moeten volgen (Projectie v2): Projectie, Gepresteerd (leunen op ProjectenNAV / Kalender),
#   Link (= jaar & "-" & maandnr).
# Marge (GENERATESERIES 0-1) en Measures 1 vallen buiten dit notebook.

from pyspark.sql import functions as F

# M: Table.FromRows(...) met Table.TransformColumnTypes (text, text)
pagina_beveiliging = spark.createDataFrame(
    [
        ("Totaal Projectleider", "Ja"),
        ("Overzicht Bonus BUM", "Ja"),
    ],
    schema="pagina string, tonen string",
)

# M: Table.FromRows(...) met Table.TransformColumnTypes (Index/Jaar/Maandnr Int64, Maand text)
# De 72 rijen uit de M (index 1..72 = jan 2021 .. dec 2026) worden volledig opgebouwd uit dezelfde reeks.
MAANDEN = ["Januari", "Februari", "Maart", "April", "Mei", "Juni", "Juli",
           "Augustus", "September", "Oktober", "November", "December"]
rows = [
    (12 * (jaar - 2021) + m, jaar, m, MAANDEN[m - 1])
    for jaar in range(2021, 2027)
    for m in range(1, 13)
]
projectie_v2_index = spark.createDataFrame(
    rows,
    schema="index long, jaar long, maandnr long, maand string",
)

# Opzoektabel postcode -> provincie (vervangt de IF-keten 'Werf Provincie' in ProjectenNAV; enkel voor land BE).
# prefix = eerste 1 of 2 tekens van de postcode. Prefixen van lengte 1 en 2 overlappen niet, dus de volgorde
# van de oorspronkelijke IF-keten speelt geen rol.
PROVINCIES = (
    [("8", "West-Vlaanderen"), ("9", "Oost-Vlaanderen"), ("5", "Namen"), ("4", "Luik"), ("2", "Antwerpen"),
     ("7", "Henegouwen")]
    + [("10", "Brussel"), ("11", "Brussel"), ("12", "Brussel"), ("13", "Waals-Brabant"), ("14", "Waals-Brabant")]
    + [(str(p), "Vlaams-Brabant") for p in (15, 16, 17, 18, 19, 30, 31, 32, 33, 34)]
    + [(str(p), "Limburg") for p in (35, 36, 37, 38, 39)]
    + [(str(p), "Luxemburg") for p in (66, 67, 68, 69)]
    + [(str(p), "Henegouwen") for p in (60, 61, 62, 63, 64, 65)]
)
ref_postcode_provincie = spark.createDataFrame(PROVINCIES, schema="prefix string, provincie string")

# ---------------------------------------------------------------------------------------------------------------------
# Referentietabellen voor de bonusberekening (beslissing C3, 25/11/2026)
# In het origineel stonden deze namen en drempels hard gecodeerd in geneste IF's van de berekende kolommen in
# Bonusprojecten (Bonus EPL, Bonus IPL, Extra EPL, Extra IPL, BUM, Bonus BUM, Variabel loon Robbe Calculator - Deel EPL).
# Ze staan hier op één plaats; nb_gold_dim_project leest ze. Een nieuwe persoon of andere schijf = één regel aanpassen.
# Namen worden in gold HOOFDLETTERONGEVOELIG vergeleken (zoals DAX), na trim.
# Later eventueel te verhuizen naar een SharePoint-lijst die de business zelf beheert.
# ---------------------------------------------------------------------------------------------------------------------

# ref_bonus_persoon: uitzonderingen per persoon (EPL = Projectleider, IPL = Interne Projectleider).
#   geen_bonus_epl  : Bonus EPL = 0                         (origineel: if(EPL = "Yves Comptdaer", 0, ...))
#   factor_epl      : vermenigvuldiger op Bonus EPL en Extra EPL (origineel: * IF(EPL = "Ludovic Baekeland", 0.5, 1),
#                     zowel in Bonus EPL als in Extra EPL; Extra EPL = Bonus EPL/1.2*0.2 krijgt de factor dus TWEE keer,
#                     zo overgenomen uit het origineel)
#   ipl_deler       : Bonus IPL = (Bonus EPL - Extra EPL) / ipl_deler vanaf het jaar ipl_deler_vanaf_jaar van de Datum CA
#                     hoofdproject (origineel: Doran Vancoillie, /5 vanaf 2023); anders Bonus EPL / standaard (3)
#   geen_extra_ipl  : Extra IPL = 0 (origineel: Doran Vancoillie, zonder jaargrens)
#   geen_bum        : als EPL: geen BUM (origineel: EPL = "Robbe Naudts" -> "")
#   bum_voor_epl    : als EPL: deze BUM (origineel: Alex en Broos, Alexander Reynaert, Broos Verlinde, Frederic Van Asten,
#                     Ludovic Baekeland, Jef Driesen -> "Robbe Naudts")
ref_bonus_persoon = spark.createDataFrame(
    [
        ("Yves Comptdaer",     True,  None, None, None, False, False, None),
        ("Ludovic Baekeland",  False, 0.5,  None, None, False, False, "Robbe Naudts"),
        ("Doran Vancoillie",   False, None, 5,    2023, True,  False, None),
        ("Robbe Naudts",       False, None, None, None, False, True,  None),
        ("Alex en Broos",      False, None, None, None, False, False, "Robbe Naudts"),
        ("Alexander Reynaert", False, None, None, None, False, False, "Robbe Naudts"),
        ("Broos Verlinde",     False, None, None, None, False, False, "Robbe Naudts"),
        ("Frederic Van Asten", False, None, None, None, False, False, "Robbe Naudts"),
        ("Jef Driesen",        False, None, None, None, False, False, "Robbe Naudts"),
    ],
    schema="naam string, geen_bonus_epl boolean, factor_epl double, ipl_deler int, ipl_deler_vanaf_jaar int, "
           "geen_extra_ipl boolean, geen_bum boolean, bum_voor_epl string",
)

# ref_bonus_projecttype: BUM op basis van het projecttype van het HOOFDproject (Project type hoofdproject).
#   Voorrang (zoals de IF-keten van het origineel):
#     1. geen_bum = True voor het projecttype (origineel: type hoofdproject INTERN -> "")
#     2. geen_bum van de EPL (ref_bonus_persoon; origineel: EPL Robbe Naudts -> "")
#     3. bum_voor_epl van de EPL (ref_bonus_persoon)
#     4. bum van het projecttype (origineel: Floorz P, PARKET KL, PLAFOND, MIX PT, TRAP, PARKET, PARKET RH, FLOORZ T,
#        WAND -> "Anthony Verhamme"; DAX vergeleek hoofdletterongevoelig, dus "Floorz P" = "FLOORZ P")
#     5. anders geen BUM ("")
ref_bonus_projecttype = spark.createDataFrame(
    [("INTERN", True, None)]
    + [(t, False, "Anthony Verhamme")
       for t in ("FLOORZ P", "PARKET KL", "PLAFOND", "MIX PT", "TRAP", "PARKET", "PARKET RH", "FLOORZ T", "WAND")],
    schema="project_type_hoofdproject string, geen_bum boolean, bum string",
)

# ref_bonus_bum: aandeel van de BUM in de Bonus EPL (origineel 'Bonus BUM': Anthony Verhamme 12,5%, Robbe Naudts 20%).
ref_bonus_bum = spark.createDataFrame(
    [("Anthony Verhamme", 0.125), ("Robbe Naudts", 0.2)],
    schema="bum string, aandeel double",
)

# ref_bonus_schijf: bonuspercentage volgens 'Verschil Marge' (= Marge NC - Marge PL hoofdproject).
#   De eerste rij (oplopende volgorde) met verschil_marge >= ondergrens geldt; ondergrens null = alle overige.
#   pct_nieuw : Datum CA hoofdproject >= datum_nieuwe_regeling (origineel: > 31/08/2024)
#   pct_oud   : anders (ook als Datum CA leeg is, want BLANK > datum is onwaar in DAX); de positieve schijven zijn x 1,2,
#               de negatieve niet (zo in het origineel)
ref_bonus_schijf = spark.createDataFrame(
    [
        (1, 0.05,  0.010, 0.010 * 1.2),
        (2, 0.04,  0.009, 0.009 * 1.2),
        (3, 0.03,  0.008, 0.008 * 1.2),
        (4, 0.02,  0.007, 0.007 * 1.2),
        (5, 0.01,  0.006, 0.006 * 1.2),
        (6, 0.0,   0.005, 0.005 * 1.2),
        (7, -0.01, 0.004, 0.004),
        (8, -0.02, 0.003, 0.003),
        (9, -0.03, 0.002, 0.002),
        (10, None, 0.001, 0.001),
    ],
    schema="volgorde int, ondergrens double, pct_nieuw double, pct_oud double",
)

# ref_bonus_parameter: overige vaste waarden uit de bonusformules (als tekst; gold zet om naar het juiste type).
ref_bonus_parameter = spark.createDataFrame(
    [
        ("datum_nieuwe_regeling", "2024-09-01",
         "Datum CA hoofdproject vanaf deze dag: pct_nieuw en geen Extra EPL/IPL (origineel: > 31/08/2024)"),
        ("ipl_deler_standaard", "3", "Bonus IPL = Bonus EPL / 3 (origineel)"),
        ("extra_aandeel", "0.1666666666666667",
         "Extra EPL/IPL = Bonus / 1,2 x 0,2 = het deel van de bonus dat uit de x 1,2 komt (origineel)"),
        ("calculator_prefix", "RN",
         "Variabel loon calculator - Deel EPL: calculatorcode begint met RN (origineel: LEFT(Calculator, 2) = \"RN\")"),
        ("calculator_aandeel_epl", "0.5", "Variabel loon calculator - Deel EPL = Bonus EPL / 2 (origineel)"),
    ],
    schema="naam string, waarde string, toelichting string",
)

for naam, df in [("lh_silver.silver.pagina_beveiliging", pagina_beveiliging),
                 ("lh_silver.silver.projectie_v2_index", projectie_v2_index),
                 ("lh_silver.silver.ref_postcode_provincie", ref_postcode_provincie),
                 ("lh_silver.silver.ref_bonus_persoon", ref_bonus_persoon),
                 ("lh_silver.silver.ref_bonus_projecttype", ref_bonus_projecttype),
                 ("lh_silver.silver.ref_bonus_bum", ref_bonus_bum),
                 ("lh_silver.silver.ref_bonus_schijf", ref_bonus_schijf),
                 ("lh_silver.silver.ref_bonus_parameter", ref_bonus_parameter)]:
    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(naam))
    print(naam, spark.read.table(naam).count())  # verwacht 2, 72, 36, 9, 10, 2, 10 en 5

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
