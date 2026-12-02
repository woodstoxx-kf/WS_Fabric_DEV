# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# Fabric notebook: validatie van het semantisch model sm_Projectstatus tegen het originele rapport Projectstatus.
#
# Werkwijze: dezelfde DAX-query's (met de ORIGINELE tabel-, kolom- en measurenamen, beslissing G1) worden uitgevoerd op
#   sm_Projectstatus via semantic link (sempy). De uitkomsten van het origineel zijn hieronder vastgelegd: ze werden op
#   26/11/2026 opgehaald uit het originele model in Power BI Desktop (gegevens van de laatste refresh, 20/11/2026).
#
# Verwachte verschillen (geen fout):
#   - nieuwe data sinds 20/11 (vooral 2026, open projecten, open klantenposten en vorderingsstaten);
#   - B6: status '5. Verloren' (origineel: 0 projecten met die status) -> verschuiving tussen de statussen;
#   - B15/A2: voorziene/gepresteerde/resterende uren (trap/trede, één definitie, geen dubbeltelling);
#   - B16/B18/B25: marges niet meer dubbel door 100 gedeeld;
#   - 'Omzet' zonder Facturen DBFACT (factuurdata 18-19 geschrapt);
#   - D1: projectie uit fct_projectie_dag (peildatum = vandaag i.p.v. 20/11).
# Een verschil dat niet door één van deze punten verklaard wordt, moet onderzocht worden.

import pandas as pd
import sempy.fabric as fabric

MODEL = "sm_Projectstatus"
pd.set_option("display.width", 250)
pd.set_option("display.max_columns", 30)


def dax(query):
    df = fabric.evaluate_dax(dataset=MODEL, dax_string=query)
    # kolomnamen 'Tabel[Kolom]' of '[Measure]' -> 'Kolom' / 'Measure'
    df.columns = [c.split("[")[-1].rstrip("]") for c in df.columns]
    return df


def vergelijk(titel, query, origineel, sleutel=None):
    """origineel: lijst van dicts (de rijen van het originele model)."""
    nieuw = dax(query)
    orig = pd.DataFrame(origineel)
    print("\n=== " + titel)
    if sleutel:
        nieuw[sleutel] = nieuw[sleutel].fillna("(leeg)").astype(str)
        orig[sleutel] = orig[sleutel].fillna("(leeg)").astype(str)
        m = orig.merge(nieuw, on=sleutel, how="outer", suffixes=(" orig", " nieuw"))
    else:
        m = pd.concat([orig.add_suffix(" orig"), nieuw.add_suffix(" nieuw")], axis=1)
    kolommen = [c for c in orig.columns if c != sleutel]
    rijen = []
    for _, r in m.iterrows():
        for c in kolommen:
            o, n = r.get(c + " orig"), r.get(c + " nieuw")
            o = None if pd.isna(o) else float(o)
            n = None if pd.isna(n) else float(n)
            verschil = None if o is None or n is None else n - o
            pct = None if not verschil or not o else verschil / abs(o) * 100
            rijen.append({sleutel or "": r.get(sleutel, "") if sleutel else "", "measure": c, "origineel": o,
                          "nieuw": n, "verschil": verschil, "verschil %": None if pct is None else round(pct, 2)})
    uit = pd.DataFrame(rijen)
    display(uit)
    return uit

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 1. Kernmeasures per jaar (via Kalender). 2019-2025 moeten (bijna) identiek zijn: de projectposten van die jaren
#    veranderen niet meer. 'Marge Nominaal' bevat ook de open vorderingsstaten (niet per jaar gefilterd, zoals origineel).
v1 = vergelijk("Kernmeasures per jaar", """
EVALUATE
SUMMARIZECOLUMNS(Kalender[Year],
 FILTER(ALL(Kalender[Year]), Kalender[Year] >= 2019 && Kalender[Year] <= 2026),
 "Totaal gefactureerd", ROUND([Totaal gefactureerd], 2),
 "Totaal Kosten", ROUND([Totaal Kosten], 2),
 "Gepresteerde uren", ROUND([Gepresteerde uren], 2),
 "Marge Nominaal", ROUND([Marge Nominaal], 2))
""", [
    {"Year": 2019, "Totaal gefactureerd": 38140.97, "Totaal Kosten": 22662.64, "Gepresteerde uren": 285.73, "Marge Nominaal": 763103.67},
    {"Year": 2020, "Totaal gefactureerd": 18859854.87, "Totaal Kosten": 15954000.27, "Gepresteerde uren": 161933.80, "Marge Nominaal": 3653479.94},
    {"Year": 2021, "Totaal gefactureerd": 19878457.69, "Totaal Kosten": 12942133.67, "Gepresteerde uren": 126046.61, "Marge Nominaal": 7683949.36},
    {"Year": 2022, "Totaal gefactureerd": 22874800.78, "Totaal Kosten": 15805152.44, "Gepresteerde uren": 123467.53, "Marge Nominaal": 7817273.68},
    {"Year": 2023, "Totaal gefactureerd": 25855574.88, "Totaal Kosten": 18558793.89, "Gepresteerde uren": 156225.96, "Marge Nominaal": 8044406.33},
    {"Year": 2024, "Totaal gefactureerd": 26211306.87, "Totaal Kosten": 17617100.34, "Gepresteerde uren": 162800.18, "Marge Nominaal": 9341831.87},
    {"Year": 2025, "Totaal gefactureerd": 28969591.53, "Totaal Kosten": 20499850.07, "Gepresteerde uren": 175910.41, "Marge Nominaal": 9217366.80},
    {"Year": 2026, "Totaal gefactureerd": 26237692.98, "Totaal Kosten": 16979566.98, "Gepresteerde uren": 155227.35, "Marge Nominaal": 10005751.34},
], sleutel="Year")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 2. Measures per status van het hoofdproject (ProjectenNAV). Totaal bestelbon en Budget Kosten volgen de budgetposten,
#    gefactureerd en kosten de projectposten; verschillen bij Open/Completed door nieuwe data.
v2 = vergelijk("Measures per status hoofdproject", """
EVALUATE
SUMMARIZECOLUMNS(ProjectenNAV[Status Hoofdproject],
 "n", COUNTROWS(ProjectenNAV),
 "Totaal bestelbon", ROUND([Totaal bestelbon], 2),
 "Budget Kosten", ROUND([Budget Kosten], 2),
 "Totaal gefactureerd", ROUND([Totaal gefactureerd], 2),
 "Totaal Kosten", ROUND([Totaal Kosten], 2),
 "Totaal Open vorderingsstaten", ROUND([Totaal Open vorderingsstaten], 2),
 "Openstaande backorders", ROUND([Openstaande backorders], 2),
 "huidige marge", ROUND([huidige marge], 4))
""", [
    {"Status Hoofdproject": None, "n": 10, "Totaal bestelbon": 945414.48, "Budget Kosten": 741785.31, "Totaal gefactureerd": 1538966.42, "Totaal Kosten": 3841100.83, "Totaal Open vorderingsstaten": 1990.59, "Openstaande backorders": -593551.94, "huidige marge": -1.4927},
    {"Status Hoofdproject": "Completed", "n": 13491, "Totaal bestelbon": 139422299.85, "Budget Kosten": 93724142.42, "Totaal gefactureerd": 143047397.44, "Totaal Kosten": 96531130.56, "Totaal Open vorderingsstaten": 914.50, "Openstaande backorders": -3625097.59, "huidige marge": 0.3252},
    {"Status Hoofdproject": "Open", "n": 4530, "Totaal bestelbon": 53242051.20, "Budget Kosten": 35488915.60, "Totaal gefactureerd": 24332064.71, "Totaal Kosten": 17994801.88, "Totaal Open vorderingsstaten": 744720.25, "Openstaande backorders": 28909986.49, "huidige marge": 0.2824},
    {"Status Hoofdproject": "Planning", "n": 9, "Totaal bestelbon": 1582916.65, "Budget Kosten": 1104271.13, "Totaal gefactureerd": 6992.00, "Totaal Kosten": 8581.93, "Totaal Open vorderingsstaten": None, "Openstaande backorders": 1575924.65, "huidige marge": -0.2274},
    {"Status Hoofdproject": "Quote", "n": 6, "Totaal bestelbon": 60357.27, "Budget Kosten": 38968.67, "Totaal gefactureerd": None, "Totaal Kosten": 3645.11, "Totaal Open vorderingsstaten": None, "Openstaande backorders": 60357.27, "huidige marge": None},
], sleutel="Status Hoofdproject")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 3. Kolommen per status (ProjectenNAV). Let op B6: in het origineel kreeg geen enkel project '5. Verloren';
#    die ±1.980 projecten stonden in Afgesloten/Order/Offerte/Prijsaanvraag. Vergelijk daarom vooral de totalen.
v3 = vergelijk("Kolommen per status", """
EVALUATE
SUMMARIZECOLUMNS(ProjectenNAV[Status],
 "n", COUNTROWS(ProjectenNAV),
 "Budget", ROUND(SUM(ProjectenNAV[Budget]), 2),
 "Nominale Marge PL", ROUND(SUM(ProjectenNAV[Nominale Marge PL]), 2),
 "Nominale Marge sales", ROUND(SUM(ProjectenNAV[Nominale Marge sales]), 2),
 "Openstaand saldo klant", ROUND(SUM(ProjectenNAV[Openstaand saldo klant]), 2))
""", [
    {"Status": "4. Afgesloten", "n": 13496, "Budget": 139424376.55, "Nominale Marge PL": 44879982.78, "Nominale Marge sales": 36140737.95, "Openstaand saldo klant": 55797721.66},
    {"Status": "3. Order", "n": 3816, "Budget": 53245025.66, "Nominale Marge PL": 9621998.90, "Nominale Marge sales": 16679716.54, "Openstaand saldo klant": 36803149.19},
    {"Status": "2. Offerte", "n": 38, "Budget": 60357.27, "Nominale Marge PL": 0.0, "Nominale Marge sales": 19313.94, "Openstaand saldo klant": 340076.68},
    {"Status": "1. Prijsaanvraag", "n": 696, "Budget": 1582916.65, "Nominale Marge PL": 0.0, "Nominale Marge sales": 509921.31, "Openstaand saldo klant": 1836895.46},
], sleutel="Status")
print("Totalen n / Budget nieuw:", v3[v3["measure"].isin(["n", "Budget"])].groupby("measure")["nieuw"].sum().to_dict(),
      "| origineel n 18046, Budget 194312676.13")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 4. Bonuspagina's (Bonusprojecten en ProjectPosten (2)). Bonus EPL/IPL/BUM volgen de bonusregels (C1-C3);
#    2020-2025 waren in gold al identiek per jaar.
v4 = vergelijk("Bonusprojecten per status hoofdproject", """
EVALUATE
SUMMARIZECOLUMNS(Bonusprojecten[Status Hoofdproject],
 "n", COUNTROWS(Bonusprojecten),
 "Bonus EPL", ROUND(SUM(Bonusprojecten[Bonus EPL]), 2),
 "Bonus IPL", ROUND(SUM(Bonusprojecten[Bonus IPL]), 2),
 "Bonus BUM", ROUND(SUM(Bonusprojecten[Bonus BUM]), 2),
 "Totaal gefactureerd 2", ROUND([Totaal gefactureerd 2], 2),
 "Totaal Kosten 2", ROUND([Totaal Kosten 2], 2))
""", [
    {"Status Hoofdproject": None, "n": 10, "Bonus EPL": 14.48, "Bonus IPL": 4.83, "Bonus BUM": 0.0, "Totaal gefactureerd 2": 1251204.39, "Totaal Kosten 2": 1916982.80},
    {"Status Hoofdproject": "Completed", "n": 13645, "Bonus EPL": 843967.71, "Bonus IPL": 281322.57, "Bonus BUM": 114156.37, "Totaal gefactureerd 2": 143334236.58, "Totaal Kosten 2": 98016229.06},
    {"Status Hoofdproject": "Open", "n": 4549, "Bonus EPL": 144289.28, "Bonus IPL": 48096.43, "Bonus BUM": 18920.02, "Totaal gefactureerd 2": 24332987.60, "Totaal Kosten 2": 18433821.41},
    {"Status Hoofdproject": "Quote", "n": 6, "Bonus EPL": None, "Bonus IPL": None, "Bonus BUM": 0.0, "Totaal gefactureerd 2": None, "Totaal Kosten 2": 3645.11},
    {"Status Hoofdproject": "Planning", "n": 9, "Bonus EPL": 6.99, "Bonus IPL": 2.33, "Bonus BUM": 0.0, "Totaal gefactureerd 2": 6992.00, "Totaal Kosten 2": 8581.93},
], sleutel="Status Hoofdproject")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 5. Overige measures over het hele model.
#    Verwacht: Omzet lager (zonder Facturen DBFACT), Voorziene/Resterende uren anders (B15/A2), Open Facturen en
#    Open Vorderingsstaten anders (dagelijkse data), projectie anders (D1 en peildatum).
v5 = vergelijk("Overige measures", """
EVALUATE ROW(
 "Omzet", ROUND([Omzet], 2),
 "Voorziene Uren", ROUND([Voorziene Uren], 2),
 "Resterende uren", ROUND([Resterende uren], 2),
 "Totaal Uren", ROUND([Totaal Uren], 2),
 "Totaal Onderaanneming", ROUND([Totaal Onderaanneming], 2),
 "Gerealiseerd", ROUND([Gerealiseerd], 2),
 "Open Facturen", ROUND([Open Facturen], 2),
 "Open Vorderingsstaten", ROUND([Open Vorderingsstaten], 2),
 "Offertebedrag", ROUND([Offertebedrag], 2),
 "Aantal Gewonnen", [Aantal Gewonnen],
 "Projectie + Gepresteerde dagen", ROUND([Projectie + Gepresteerde dagen], 2),
 "Omzet + projectie omzet", ROUND([Omzet + projectie omzet], 2))
""", [{
    "Omzet": 198490265.57, "Voorziene Uren": 1111352.81, "Resterende uren": 49455.23, "Totaal Uren": 8453296.89,
    "Totaal Onderaanneming": 35052902.67, "Gerealiseerd": 293558869.19, "Open Facturen": 3317116.78,
    "Open Vorderingsstaten": 747625.34, "Offertebedrag": 725729347.56, "Aantal Gewonnen": 2240,
    "Projectie + Gepresteerde dagen": 154943.84, "Omzet + projectie omzet": 229769927.36,
}])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 6. Nieuwe en herschreven measures (G3, D1): moeten een waarde geven, er is geen origineel om mee te vergelijken.
display(dax("""
EVALUATE ROW(
 "Projectie + omzet huidig jaar", [Projectie + omzet huidig jaar],
 "Projectie + omzet volgend jaar", [Projectie + omzet volgend jaar],
 "Projectie + gepresteerd huidig jaar", [Projectie + gepresteerd huidig jaar],
 "Totaal kosten vorig jaar", [Totaal kosten vorig jaar],
 "Totaal kosten huidig jaar", [Totaal kosten huidig jaar],
 "Gemiddelde vorig jaar", [Gemiddelde vorig jaar],
 "Gemiddelde huidig jaar", [Gemiddelde huidig jaar],
 "Aantal projecten in uitvoering", [Aantal projecten in uitvoering],
 "Totaal", [Totaal],
 "Waarde van Marge", [Waarde van Marge])
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
