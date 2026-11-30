# Rapport "Projectstatus voorstel" (30/11/2026)

Apart rapport op hetzelfde model (sm_Projectstatus), om een overzichtelijker rapport voor te stellen. Het rapport
"Projectstatus" blijft ongewijzigd in gebruik. Basis: gebruiksrapport november (Dashboard 65% van de weergaven).

## Pagina 1: Dashboard
- Zelfde visuals, berekeningen en filters als het Dashboard van Projectstatus: dezelfde cijfers.
- Weg: 36 knoppen per persoon en alle bladwijzers. De beveiliging per gebruiker toont al de eigen projecten;
  keuzelijsten EPL en IPL (kopie van Status / Project) voor wie meer mag zien.
- Indeling: kop met logo, titel en uitleg; twee rijen van vijf kerncijfers (opvolging; inkoop, materiaal en planning);
  commercieel afgesloten en garanties met de keuze van jaar en maand; workload; facturen, care, omzet, productietermijn;
  omzet per maand; projectie plaatsing.
- Huisstijl van woodstoxx.be (stylesheet): oranje #FF6300 als accent, #242320 voor tekst, #EBEAED als achtergrond.
  Lettertype van de site (AtAero) bestaat niet in Power BI: Segoe UI. Thema WoodstoxxVoorstel.json.
- Rood alleen voor cijfers die actie vragen (vorderingsstaten > 8 dagen, niet ingeplande en gepasseerde dagen).

## Model
- Vorderingsstaten[Bedrag] en Klantenposten[Resterend bedrag] krijgen de euronotatie (waren zonder notatie). Geldt ook voor Projectstatus.

Opgebouwd met een script (scratchpad bouw_voorstel.py) dat het Dashboard uit Projectstatus.Report kopieert en herschikt.
Fijne afwerking (uitlijning, lettergroottes) gebeurt na een eerste blik in Fabric.

## Verfijning 1 (30/11, na eerste blik in Fabric)
Kortere titels van de kerncijfers; keuzelijsten jaar en maand commercieel afgesloten met leesbare naam, als keuzelijst
boven de twee tabellen (die elk de halve breedte krijgen, geen schuifbalk meer); labels van de inkooporderkaarten
(Aantal orders, Openstaand bedrag); kortere uitleg in de kop; keuzelijst Jaar - Begindatum hoger.
Gegevenslabels in 'Omzet per maand' en 'Projectie plaatsing' uitgezet (overlappende bedragen); waarden via tooltip.

## Labels huidig jaar (30/11)
In 'Omzet per maand' en 'Projectie plaatsing' alleen labels op de staven van het huidige jaar en op de lijn
'Projectie + … huidig jaar' (omzet in miljoen met 1 decimaal, dagen zonder decimalen). De jaren 2024 en 2025 en de
andere lijnen zijn per reeks uitgezet. Aandachtspunt: bij een nieuw jaar (2027) het vorige jaar (2026) aan de lijst
met uitgezette jaren toevoegen. Tooltip toont Maand en Jaar in plaats van MonthNameLong en Year.
Bijgestuurd: alleen de lijn 'Projectie + … huidig jaar' krijgt labels. De staven zijn per jaar uitgezet voor 2015–2040 (uitzetten via de
berekening werkt niet bij staven die per jaar opgesplitst zijn); geen dubbele bedragen en geen onderhoud per jaar tot 2040.
Notatie: Notatie van Projectie + gepresteerd huidig/volgend jaar: #,0.0 (scheidingsteken duizendtallen).
