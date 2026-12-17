# Definities voor Copilot (stand 17/12/2026)

Bron: invulpagina "Definities voor Copilot" (https://claude.ai/artifact/HfxMvTtVTNvmFMkCaMsssz). Arne Casteleyn vulde
de velden, begrippen en vragen in op 30/11/2026 en de bedrijfscontext op 07/12/2026. Lytix heeft alles nagekeken.
De export van alle antwoorden staat in `docs/klant/antwoorden/definities-copilot.json`.
De omschrijvingen van de velden staan als beschrijving (///) in het model sm_Projectstatus. Dit document bevat daarnaast
de bedrijfscontext en de begrippen (basis voor de AI-instructies), de vaste vragen (basis voor de geverifieerde
antwoorden) en de keuze welke velden Copilot niet mag gebruiken (AI-schema).

Verwerkt in de Data Agent "Projectstatus Agent" (17/12, in het concept, nog te publiceren in Fabric):
- AI-instructies (`Files/Config/draft/stage_config.json`): bedrijfscontext, begrippen, regels en vaste vragen.
- Bron sm_Projectstatus (`draft/semantic-model-sm_Projectstatus/datasource.json`): de tabellen en velden uit het
  AI-schema hieronder staan niet meer aangevinkt.
Voor Copilot in Power BI (Prep data for AI op het model) dezelfde tekst gebruiken als AI-instructies.

## Nog open
- Vraag bij Extra status / Datum CA: wordt de afsluitdatum in Business Central ingevuld bij 9-COMM. AFGESLOTEN?
- Vraag bij Bestelbon: is de bestelbon de getekende verkoopofferte, met als bedrag de gebudgetteerde omzet? Voorlopig zo
  opgenomen in de beschrijving van Totaal bestelbon.
- Begrip Vorderingsstaat: de tekst van de klant bevat "(voorstel)". Dat is weggelaten; nog te bevestigen dat er niets
  meer bij hoort.
Op deze drie vragen is tot 17/12 niet geantwoord op de invulpagina.

## Bedrijfscontext (ingevuld door de klant op 07/12, licht geredigeerd)
Woodstoxx levert en plaatst houten bekleding, opgedeeld in twee grote groepen: binnenwerken en buitenwerken. Binnen die
groepen wordt alles ook opgedeeld in klantgroepen en productgroepen.

1. **Verkoop.** Een project start in de verkoopfase met een opportuniteit in Salesforce, waarop één of meer offertes
   gemaakt worden. Wordt de opportuniteit gewonnen, dan wordt één van die offertes omgezet in een project. Het project
   krijgt een interne en een externe projectleider; ook de verkoper en de calculator worden bijgehouden. Bij de verkoop
   worden de orderentry sales en de marge sales vastgelegd, zodat de nacalculatie kan tonen hoe de uiteindelijke marge
   zich verhoudt tot de verkochte.
2. **Opmeting.** Na de toewijzing gebeurt een opmeting ter plaatse. Op basis van het verslag maakt de interne
   projectleider een offerte na opmeting (ONO). De klant keurt die opnieuw goed en daarna wordt het budget van het
   project overschreven met deze offerte.
3. **Uitvoering.** Goederen, onderaanneming en materieel worden ingekocht vanop de projectplanningsregels (middellijst)
   van het project. Voorraadgoederen worden vanuit de projectplanningsregels op een logistiek order geplaatst en naar de
   werf geleverd. Eigen plaatsers registreren hun uren via Geodynamics; die worden ingelezen in Business Central en
   rechtstreeks op het project geboekt.
4. **Facturatie.** Facturen worden opgemaakt via vorderingsstaten, die de klant eerst goedkeurt. Na de laatste
   verkoopfactuur wordt het project gemarkeerd als commercieel afgesloten (CA), met de datum van afsluiten.
5. **Nacalculatie.** Elk trimester worden de afgesloten projecten van de vorige periode overlopen: voor- en nacalculatie
   worden vergeleken om fouten in de toekomst te vermijden.

Belangrijk: een project kan bestaan uit een hoofdproject met meerdere deelprojecten. Alle berekeningen gebeuren altijd
voor de volledige projectboom, dus voor alle projecten met hetzelfde hoofdproject.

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
