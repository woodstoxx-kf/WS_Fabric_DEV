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
#        ref_security_persoon, ref_security_regel (beveiliging per gebruiker, F1-F5)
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

# ---------------------------------------------------------------------------------------------------------------------
# Referentietabellen voor de beveiliging per gebruiker (dynamische RLS), beslissingen F1-F5 van 26/11/2026
# ---------------------------------------------------------------------------------------------------------------------
# Origineel: 25 vaste RLS-rollen (één per persoon) in Projectstatus.SemanticModel/definition/roles, met namen, IPL-codes en
#   projecttypes uitgeschreven in de DAX-filters op ProjectenNAV, Bonusprojecten, Woodstoxx Care en Pagina Beveiliging
#   (plus BetaaldeBonus en Facturen DBFACT, die met de Excel-bronnen vervallen). Wie in welke rol zit, stond in de
#   Power BI-service, niet in het model.
# Nieuw: één dynamische rol in het semantisch model die op USERPRINCIPALNAME() (het e-mailadres van de aangemelde
#   gebruiker) filtert. De rechten staan in twee lijsten:
#   ref_security_persoon : één rij per persoon (de 25 rollen), met e-mailadres en de pagina-vlag
#   ref_security_regel   : de filterregels per persoon; nb_gold_security zet ze om naar lh_gold.projectstatus.security_*.
#
# Beheer (F3): nu hier als code (onder Git, gecontroleerd per wijziging), net als de bonusregels.
#   OPTIE VOOR LATER: deze twee lijsten verhuizen naar een SharePoint-lijst (bv. op de site Projectleiding) die HR of de
#   directie zelf bijhoudt, met de kolommen van ref_security_persoon en ref_security_regel. Dan komt er een query in een
#   dataflow (zoals df_sharepnt_woodstock_care) naar bronze en leest dit notebook bronze in plaats van de lijsten
#   hieronder. Voordeel: geen ontwikkelaar nodig voor een nieuwe medewerker. Nadeel: wijzigingen zijn niet meer
#   gecontroleerd en geversioneerd; wie de lijst kan bewerken, bepaalt wie wat ziet (toegang tot die lijst beperken).
#
# Bereiken (kolom 'bereik'):
#   project : welke projecten iemand ziet in het rapport (origineel ProjectenNAV). Via de relaties volgen de
#             projectposten, klantenposten, vorderingsstaten, middellijst, offertes, enz.
#   bonus   : welke projecten iemand ziet op de bonuspagina's (origineel Bonusprojecten). Apart bereik (F2), omdat veel
#             personen daar andere projecten zien dan in de rest van het rapport.
#   care    : welke Care-tickets (origineel Woodstoxx Care[Toegewezen aan]). Wie GEEN care-regel heeft, ziet ALLE tickets
#             (zo in het origineel: 12 van de 25 rollen hadden geen filter op Care).
# Regeltypes (kolom 'regeltype'); meerdere regels binnen hetzelfde bereik tellen op (OF, zoals || in de originele rollen):
#   epl         : Projectleider (EPL) = waarde
#   ipl         : Interne projectleider (IPL-code) = waarde
#   projecttype : Projecttype (van het project zelf, niet van het hoofdproject) = waarde
#   toegewezen  : Care-ticket toegewezen aan = waarde
#   alles       : geen filter binnen dat bereik
# Vergelijkingen zijn hoofdletterongevoelig na trim, zoals DAX.
#
# Bevestiging door de klant (26/11/2026): alle rechten nagekeken. Aanpassingen t.o.v. de originele rollen:
#   - Anke, Frederic, Jef, Ludovic: niet meer actief -> geen toegang (actief = False in ref_security_persoon).
#   - Dirk en Samie: op de bonuspagina's ook EPL 'Dirk en Samie'.
#   - Doran: op de bonuspagina's enkel IPL DV (B24 vervalt daarmee: de EPL-codes worden niet meer gebruikt).
#   - Vincent L: geen BUM-pagina's meer.
#   - B23 (Robbe) en de overige verschillen tussen rapport en bonuspagina's: bevestigd zoals hieronder.
# Fouten en eigenaardigheden in de originele rollen (F4), zoals oorspronkelijk gedocumenteerd:
#   B23 VERBETERD: rol Robbe filterde ProjectenNAV op "Alexander Reaynaert" (typfout); Robbe zag de projecten van
#       Alexander Reynaert daardoor niet in het rapport (wel op de bonuspagina's). Hier: "Alexander Reynaert".
#   B24 VERBETERD: rol Doran filterde Bonusprojecten op EPL = "AR", "FVA", "RN", "PW" (codes), maar de kolom EPL bevat
#       volledige namen; die delen vonden niets (Doran zag alleen de IPL's SS en DV). Hier vertaald naar de namen:
#       AR = Alexander Reynaert, FVA = Frederic Van Asten, RN = Robbe Naudts, PW = Pieter Winne (aanname op basis van de
#       codes in BetaaldeBonus/Facturen DBFACT van dezelfde rollen).
#   LETTERLIJK OVERGENOMEN, maar na te kijken of het zo bedoeld is:
#     - Anthony: ziet in het rapport ook IPL DV en RSE, op de bonuspagina's niet.
#     - Dirk: ziet in het rapport ook EPL "Dirk en Samie", op de bonuspagina's alleen "Dirk Notebaert".
#     - Samie: ziet in het rapport ook EPL "Dirk Notebaert" (maar niet "Dirk en Samie"), op de bonuspagina's alleen
#       "Samie Boudry".
#     - Robbe: ziet op de bonuspagina's ook EPL "Jef Driesen", in het rapport niet; in het rapport wel "Jurgen Lagrange"
#       en "Pieter Winne", op de bonuspagina's niet.
#     - Vincent L: geen projectfilter in het origineel -> ziet ALLE projecten (regel 'alles').
#     - Alexander, Broos, Doran, Jurgen zien in het rapport een vaste lijst projecttypes (team buitenwerk); Ludovic een
#       kortere lijst (zonder GT RH, WAND, PLAFOND); Pieter zijn eigen projecten + FLOORZ P / FLOORZ T / FLOORZ TEG.
#     - Anke, Anthony, Camille, Celine, Dirk, Doran, Elya, Josefien, Mégane, Rafael, Robbe, Vincent L hebben geen
#       Care-regel en zien dus alle Care-tickets.
#     - Pagina's 'Totaal Projectleider' en 'Overzicht Bonus BUM': alleen Anthony, Robbe en Vincent L (geen filter op
#       Pagina Beveiliging); alle andere rollen filterden Tonen = "Nee" (= niets zichtbaar).
#   Tabellen zonder relatie met de projecten (o.a. Calculatie, Visual Planning, Planning) worden voor niemand gefilterd,
#   zoals in het origineel.

# ref_security_persoon: e-mailadres (Microsoft 365-aanmelding) nog door de klant aan te vullen (None = nog onbekend;
#   een persoon zonder e-mailadres krijgt in het model niets te zien).
#   mag_bum_paginas = True: ziet de pagina's 'Totaal Projectleider' en 'Overzicht Bonus BUM'.
# BEVESTIGD DOOR DE KLANT (26/11/2026, via het formulier 'Toegang Projectstatus'): e-mailadressen, volledige namen en
#   rechten. Personen die niet meer actief zijn, blijven in de lijst (documentatie) met actief = False: zij krijgen in het
#   model geen toegang meer (nb_gold_security neemt hun regels niet mee).
# Kolommen: persoon = naam van de originele rol; email = Microsoft 365-aanmelding (in het model hoofdletterongevoelig);
#   mag_bum_paginas = ziet 'Totaal Projectleider' en 'Overzicht Bonus BUM'; actief = krijgt toegang.
ref_security_persoon = spark.createDataFrame(
    [
        ("Alexander", "Alexander Reynaert", "alexander.reynaert@woodstoxx.be", False, True),
        ("Anke", "Anke Mertens", "anke.mertens@woodstoxx.be", False, False),          # klant: niet meer actief
        ("Anthony", "Anthony Verhamme", "anthony.verhamme@woodstoxx.be", True, True),
        ("Broos", "Broos Verlinde", "broos.verlinde@woodstoxx.be", False, True),
        ("Camille", "Camille Roelens", "camille.roelens@woodstoxx.be", False, True),
        ("Celine", "Celine Depoortere", "celine.depoortere@woodstoxx.be", False, True),
        ("Dirk", "Dirk Notebaert", "dirk.notebaert@woodstoxx.be", False, True),
        ("Doran", "Doran Vancoillie", "doran.vancoillie@woodstoxx.be", False, True),
        ("Elya", "Elya Delanote", "elya.delanote@woodstoxx.be", False, True),
        ("Frederic", "Frederic Van Asten", "frederic.vanasten@woodstoxx.be", False, False),  # klant: niet meer actief
        ("Guilian", "Guilian Herst", "guilian.herst@woodstoxx.be", False, True),
        ("Jef", "Jef Driesen", "jef.driesen@woodstoxx.be", False, False),            # klant: niet meer actief
        ("Jens", "Jens Van Loon", "jens.vanloon@woodstoxx.be", False, True),
        ("Josefien", "Josefien Vanderstraete", "josefien.vanderstraete@woodstoxx.be", False, True),  # 27/11: typfout in e-mailadres gecorrigeerd
        ("Jurgen", "Jurgen Lagrange", "jurgen.lagrange@woodstoxx.be", False, True),
        ("Ludovic", "Ludovic Baekeland", "ludovic.baekeland@woodstoxx.be", False, False),  # klant: niet meer actief
        ("Mégane", "Mégane Mollen", "megane.mollen@woodstoxx.be", False, True),
        ("Patrik", "Patrik Perremans", "patrik.perremans@woodstoxx.be", False, True),
        ("Pieter", "Pieter Winne", "pieter.winne@woodstoxx.be", False, True),
        ("Rafael", "Rafaël Sabbe", "rafael.sabbe@woodstoxx.be", False, True),
        ("Robbe", "Robbe Naudts", "robbe.naudts@woodstoxx.be", True, True),
        ("Samie", "Samie Boudry", "samie.boudry@woodstoxx.be", False, True),
        ("Stijn", "Stijn Vanfleteren", "stijn.vanfleteren@woodstoxx.be", False, True),
        ("Timon", "Timon Rieberghs", "timon.rieberghs@woodstoxx.be", False, True),
        ("Vincent L", "Vincent Lanssens", "vincent.lanssens@woodstoxx.be", False, True),  # klant: geen BUM-pagina's
    ],
    schema="persoon string, volledige_naam string, email string, mag_bum_paginas boolean, actief boolean",
)

BUITENWERK = ["FLOORZ T", "GEVEL", "GT RH", "MIX GT", "WAND", "PLAFOND", "TERRAS", "TERRAS KL", "MIX"]


def regels(persoon, bereik, regeltype, waarden, bron):
    return [(persoon, bereik, regeltype, w, bron) for w in waarden]


R = []
# --- Alexander
R += regels("Alexander", "project", "projecttype", BUITENWERK, "rol Alexander: ProjectenNAV op Project type")
R += regels("Alexander", "bonus", "epl", ["Alexander Reynaert", "Alex en Broos"], "rol Alexander: Bonusprojecten")
R += regels("Alexander", "care", "toegewezen", ["Alexander Reynaert"], "rol Alexander: Woodstoxx Care")
# --- Anke
R += regels("Anke", "project", "epl", ["Anke Mertens"], "rol Anke")
R += regels("Anke", "bonus", "epl", ["Anke Mertens"], "rol Anke")
# --- Anthony (ziet in het rapport ook IPL DV en RSE, op de bonuspagina's niet: letterlijk overgenomen)
R += regels("Anthony", "project", "ipl", ["AV", "GH", "MM", "CD", "DV", "TT", "CR", "VL", "RSE", "JV"], "rol Anthony")
R += regels("Anthony", "bonus", "ipl", ["AV", "GH", "MM", "CD", "TT", "CR", "VL", "JV"], "rol Anthony")
# --- Broos
R += regels("Broos", "project", "projecttype", BUITENWERK, "rol Broos: ProjectenNAV op Project type")
R += regels("Broos", "bonus", "epl", ["Broos Verlinde", "Alex en Broos"], "rol Broos")
R += regels("Broos", "care", "toegewezen", ["Broos Verlinde"], "rol Broos")
# --- Camille
R += regels("Camille", "project", "ipl", ["AV", "GH", "MM", "CD", "TT", "CR", "RSE", "JV"], "rol Camille")
R += regels("Camille", "bonus", "ipl", ["CR"], "rol Camille")
# --- Celine
R += regels("Celine", "project", "ipl", ["AV", "GH", "MM", "CD", "CR", "RSE"], "rol Celine")
R += regels("Celine", "bonus", "ipl", ["CD"], "rol Celine")
# --- Dirk (rapport ook 'Dirk en Samie', bonus niet: letterlijk overgenomen)
R += regels("Dirk", "project", "epl", ["Dirk Notebaert", "Dirk en Samie"], "rol Dirk")
R += regels("Dirk", "bonus", "epl", ["Dirk Notebaert", "Dirk en Samie"], "rol Dirk; klant 26/11: Dirk en Samie ook bij bonus")
# --- Doran (bonus: enkel IPL DV, bevestigd door de klant 26/11/2026; B24 vervalt)
R += regels("Doran", "project", "projecttype", BUITENWERK, "rol Doran: ProjectenNAV op Project type")
R += regels("Doran", "bonus", "ipl", ["DV"], "klant 26/11: bonuspagina's enkel IPL DV (vervangt de originele rol: IPL SS/DV + EPL-codes, en de B24-vertaling)")
# --- Elya
R += regels("Elya", "project", "epl", ["Elya Delanote"], "rol Elya")
R += regels("Elya", "bonus", "epl", ["Elya Delanote"], "rol Elya")
# --- Frederic
R += regels("Frederic", "project", "epl", ["Frederic Van Asten"], "rol Frederic")
R += regels("Frederic", "bonus", "epl", ["Frederic Van Asten"], "rol Frederic")
R += regels("Frederic", "care", "toegewezen", ["Frederic Van Asten"], "rol Frederic")
# --- Guilian
R += regels("Guilian", "project", "ipl", ["AV", "GH", "MM", "CD", "RSE", "VL"], "rol Guilian")
R += regels("Guilian", "bonus", "ipl", ["GH"], "rol Guilian")
R += regels("Guilian", "bonus", "epl", ["Guilian Herst"], "rol Guilian")
R += regels("Guilian", "care", "toegewezen", ["Guilian Herst"], "rol Guilian")
# --- Jef
R += regels("Jef", "project", "epl", ["Jef Driesen"], "rol Jef")
R += regels("Jef", "bonus", "epl", ["Jef Driesen"], "rol Jef")
R += regels("Jef", "care", "toegewezen", ["Jef Driesen"], "rol Jef")
# --- Jens
R += regels("Jens", "project", "epl", ["Jens Van Loon"], "rol Jens")
R += regels("Jens", "bonus", "epl", ["Jens Van Loon"], "rol Jens")
R += regels("Jens", "care", "toegewezen", ["Jens Van Loon"], "rol Jens")
# --- Josefien
R += regels("Josefien", "project", "ipl", ["AV", "GH", "MM", "CD", "TT", "CR", "RSE", "JV", "VL"], "rol Josefien")
R += regels("Josefien", "bonus", "ipl", ["JV"], "rol Josefien")
# --- Jurgen
R += regels("Jurgen", "project", "projecttype", BUITENWERK, "rol Jurgen: ProjectenNAV op Project type")
R += regels("Jurgen", "bonus", "epl", ["Jurgen Lagrange"], "rol Jurgen")
R += regels("Jurgen", "care", "toegewezen", ["Jurgen Lagrange"], "rol Jurgen")
# --- Ludovic (kortere lijst projecttypes dan de andere buitenwerk-rollen)
R += regels("Ludovic", "project", "projecttype", ["FLOORZ T", "GEVEL", "MIX GT", "TERRAS", "TERRAS KL", "MIX"], "rol Ludovic")
R += regels("Ludovic", "bonus", "epl", ["Ludovic Baekeland"], "rol Ludovic")
R += regels("Ludovic", "care", "toegewezen", ["Ludovic Baekeland"], "rol Ludovic")
# --- Mégane
R += regels("Mégane", "project", "ipl", ["AV", "GH", "MM", "CD", "CR", "RSE"], "rol Mégane")
R += regels("Mégane", "bonus", "ipl", ["MM"], "rol Mégane")
# --- Patrik
R += regels("Patrik", "project", "epl", ["Patrik Perremans"], "rol Patrik")
R += regels("Patrik", "bonus", "epl", ["Patrik Perremans"], "rol Patrik")
R += regels("Patrik", "care", "toegewezen", ["Patrik Perremans"], "rol Patrik")
# --- Pieter (eigen projecten + FLOORZ-types)
R += regels("Pieter", "project", "epl", ["Pieter Winne"], "rol Pieter")
R += regels("Pieter", "project", "projecttype", ["FLOORZ P", "FLOORZ T", "FLOORZ TEG"], "rol Pieter")
R += regels("Pieter", "bonus", "epl", ["Pieter Winne"], "rol Pieter")
R += regels("Pieter", "care", "toegewezen", ["Pieter Winne"], "rol Pieter")
# --- Rafael
R += regels("Rafael", "project", "ipl", ["AV", "GH", "MM", "CD", "CR", "RSE", "JV"], "rol Rafael")
R += regels("Rafael", "bonus", "ipl", ["RSE"], "rol Rafael")
# --- Robbe (B23: "Alexander Reaynaert" verbeterd; verschillen rapport/bonus letterlijk overgenomen)
R += regels("Robbe", "project", "epl", ["Alexander Reynaert"], "rol Robbe, B23: origineel 'Alexander Reaynaert' (typfout)")
R += regels("Robbe", "project", "epl", ["Frederic Van Asten", "Jurgen Lagrange", "Robbe Naudts", "Pieter Winne",
                                        "Broos Verlinde", "Ludovic Baekeland", "Alex en Broos"], "rol Robbe")
R += regels("Robbe", "bonus", "epl", ["Alexander Reynaert", "Frederic Van Asten", "Robbe Naudts", "Broos Verlinde",
                                      "Ludovic Baekeland", "Alex en Broos", "Jef Driesen"], "rol Robbe")
# --- Samie
R += regels("Samie", "project", "epl", ["Samie Boudry", "Dirk Notebaert"], "rol Samie")
R += regels("Samie", "bonus", "epl", ["Samie Boudry", "Dirk en Samie"], "rol Samie; klant 26/11: Dirk en Samie ook bij bonus")
R += regels("Samie", "care", "toegewezen", ["Samie Boudry"], "rol Samie")
# --- Stijn
R += regels("Stijn", "project", "epl", ["Stijn Vanfleteren"], "rol Stijn")
R += regels("Stijn", "bonus", "epl", ["Stijn Vanfleteren"], "rol Stijn")
R += regels("Stijn", "care", "toegewezen", ["Stijn Vanfleteren"], "rol Stijn")
# --- Timon
R += regels("Timon", "project", "epl", ["Timon Rieberghs"], "rol Timon")
R += regels("Timon", "bonus", "epl", ["Timon Rieberghs"], "rol Timon")
R += regels("Timon", "care", "toegewezen", ["Timon Rieberghs"], "rol Timon")
# --- Vincent L (geen projectfilter in het origineel)
R += regels("Vincent L", "project", "alles", [None], "rol Vincent L: geen filter op ProjectenNAV")
R += regels("Vincent L", "bonus", "ipl", ["SS", "TT", "VL"], "rol Vincent L")

ref_security_regel = spark.createDataFrame(R, schema="persoon string, bereik string, regeltype string, waarde string, bron string")

for naam, df in [("lh_silver.silver.pagina_beveiliging", pagina_beveiliging),
                 ("lh_silver.silver.projectie_v2_index", projectie_v2_index),
                 ("lh_silver.silver.ref_postcode_provincie", ref_postcode_provincie),
                 ("lh_silver.silver.ref_bonus_persoon", ref_bonus_persoon),
                 ("lh_silver.silver.ref_bonus_projecttype", ref_bonus_projecttype),
                 ("lh_silver.silver.ref_bonus_bum", ref_bonus_bum),
                 ("lh_silver.silver.ref_bonus_schijf", ref_bonus_schijf),
                 ("lh_silver.silver.ref_bonus_parameter", ref_bonus_parameter),
                 ("lh_silver.silver.ref_security_persoon", ref_security_persoon),
                 ("lh_silver.silver.ref_security_regel", ref_security_regel)]:
    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(naam))
    print(naam, spark.read.table(naam).count())  # verwacht 2, 72, 36, 9, 10, 2, 10, 5, 25 en (aantal regels)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
