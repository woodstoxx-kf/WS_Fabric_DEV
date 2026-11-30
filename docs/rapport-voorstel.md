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
- Vorderingsstaten[Bedrag] krijgt de euronotatie (was zonder notatie: "310.313.77"). Geldt ook voor Projectstatus.

Opgebouwd met een script (scratchpad bouw_voorstel.py) dat het Dashboard uit Projectstatus.Report kopieert en herschikt.
Fijne afwerking (uitlijning, lettergroottes) gebeurt na een eerste blik in Fabric.
