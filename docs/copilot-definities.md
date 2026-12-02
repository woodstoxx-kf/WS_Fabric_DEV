# Definities voor Copilot (stand 02/12/2026)

Bron: invulpagina "Definities voor Copilot" (https://claude.ai/artifact/HfxMvTtVTNvmFMkCaMsssz), ingevuld door Arne
Casteleyn op 30/11/2026, nagekeken door Lytix. De omschrijvingen van de velden staan als beschrijving (///) in het model
sm_Projectstatus. Dit document bevat daarnaast de begrippen (basis voor de AI-instructies), de vaste vragen (basis voor de
geverifieerde antwoorden) en de keuze welke velden Copilot niet mag gebruiken (AI-schema).

## Nog open
- Bedrijfscontext (algemene uitleg over Woodstoxx en het verloop van een project): nog niet ingevuld.
- Vraag bij Extra status / Datum CA: wordt de afsluitdatum in Business Central ingevuld bij 9-COMM. AFGESLOTEN?
- Vraag bij Bestelbon: is de bestelbon de getekende verkoopofferte, met als bedrag de gebudgetteerde omzet? Voorlopig zo
  opgenomen in de beschrijving van Totaal bestelbon.

## AI-schema: niet gebruiken door Copilot
Combinatie, Herstelling (hoofdproject), Gestart, Gepasseerde dagen, Niet ingeplande dagen, Productietermijn in werkdagen,
Bonus EPL / Bonus IPL. Daarnaast: de tabellen Bonusprojecten, ProjectPosten (2), Pagina Beveiliging en security_* (dubbel,
technisch of afgeschermd), en alle verborgen kolommen.

## Begrippen (voor de AI-instructies)
| Begrip | Betekenis |
|---|---|
| EPL | Externe projectleider; volgt het project op de werf en bij de klant op. |
| IPL | Interne projectleider; volgt het project intern op (bestellingen, planning, facturatie). |
| PL | Projectleider, gelijk aan de externe projectleider. |
| BUM | Business Unit Manager, verantwoordelijke voor de afdeling binnenwerken of buitenwerken. |
| CA | Commercieel afgesloten: het project is afgewerkt en de laatste verkoopfactuur is opgemaakt; er komt geen extra omzet meer, wel kunnen er nog kosten geboekt worden. Extra status 9-COMM. AFGESLOTEN. |
| Hoofdproject en deelproject | Worden meestal samen bekeken op vlak van omzet, kosten en marge. |
| ONO | Offerte na opmeting: de offerte na opmeting door de projectleider, het finale budget voor de opstart van het project. |
| OVO | Offerte voor opmeting: de offerte uit de verkoopfase, gemaakt door de verkoper/calculator; het budget bij aanmaak van het project. |
| KBG / KL | Klantenbegeleiding. |
| KE | Externe klantenbegeleiding. |
| WIP | Work in progress: de omzet die te veel of te weinig gefactureerd werd op basis van de vordering der werken. De vordering der werken wordt bepaald door de geboekte kosten, afgezet tegen de marge van het budget, om te weten hoeveel er gefactureerd zou moeten zijn om die marge te halen. |
| Woodstoxx Care | De serviceafdeling van Woodstoxx. |
| Garantie & Service | Projecten die vallen onder garantie, of serviceprojecten. |
| Vorderingsstaat | Tussentijdse afrekening van uitgevoerde werken. |
| Bestelbon | Verkoopofferte (zie open vraag). |
| Backorder | Het totale budget omzet op lopende projecten min wat al gefactureerd werd op die projecten. |
| Bewakingscode | Opsplitsing van de kosten uit het budget in deeldomeinen: uren (eigen plaatsers), materiaal, materieel, onderaanneming, transport (horizontaal of verticaal) en commissie; ook de omzet heeft een eigen code. In het model: 100 = eigen uren, 300 = onderaanneming, 950 = omzet. |
| Middellijst | Synoniem van de projectplanningsregels: overzicht van alle goederen en diensten die nodig zijn om het project uit te voeren; van daaruit worden inkooporders en logistieke orders gemaakt. |
| Extra status | Deelstatus van het project (genummerde codes, bv. 9-COMM. AFGESLOTEN, 12-VERLOREN). |
| Binnenwerk en buitenwerk | Opsplitsing van de projecten in de afdeling binnenwerk (parket, vloeren en trappen) of buitenwerk (gevel en terras). |
| Prior | Projecten die tijdens de volledige looptijd extra opgevolgd moeten worden omdat ze een risico dragen: complex dossier, moeilijke klant, custom product. |

## Vaste vragen (voor de geverifieerde antwoorden)
| Vraag | Antwoord staat op |
|---|---|
| Welke van mijn projecten liggen over budget? | Extra Opvolging WIP |
| Welke van mijn projecten starten binnenkort op? | Status / Project |
| Welke vorderingsstaten staan al te lang open? | Overzicht vorderingsstaten |
