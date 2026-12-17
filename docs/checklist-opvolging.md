# Checklist: opvolging van de nok-punten (stand 17/12/2026)

Bron: online checklist (https://claude.ai/artifact/CHb1W7Rjyq3YARutfZDVsx), laatst ingevuld door de klant op 07/12/2026.
Export van alle antwoorden: `docs/klant/antwoorden/checklist.json`.

Resultaat: 38 pagina's, waarvan 31 ok, 2 nvt (Dashboard Floorz, Goed te keuren) en 4 nok. Bij 1 pagina die ok is, staan
de bladwijzers op nok (Bankwaarborgen). De 3 algemene punten (datumweergave, snelheid, verborgen pagina's) zijn ok.

## Dashboard (nok): "Niet ingeplande dagen en gepasseerde dagen"
Al verklaard als bewust verschil (pagina Verschillen Dashboard, https://claude.ai/artifact/Xt3TY8848dfejjjb6avpYv):
- Niet ingeplande dagen: in het origineel altijd leeg, omdat de formule testte op een datum die in Power Query al
  leeggemaakt was (B17). Nu: de voorziene dagen van hoofdprojecten zonder begin- of einddatum (± 160 dagen).
- Gepasseerde dagen: lager dan in het origineel (637 tegenover 730), omdat regels voor trap en trede niet meer meetellen,
  behalve plaatsing, en omdat er nu overal één definitie van de voorziene uren geldt (B8/B15).

Al bevestigd door de klant (vermeld op de statuspagina, overzicht van de pagina's). Geen aanpassing nodig; in de
checklist mag Dashboard op "klopt".

## Inkooporders (nok): klein verschil bij de openstaande orders, alle orders gelijk
- Bladwijzer "Openstaande inkooporders" = bladwijzer "Alle orders" + visualfilter `Sum(AankoopPosten[Nog te factureren]) <> 0`
  op de tabel (bladwijzer `Bookmark64d1d27e444c6d651476`). Er zijn geen andere verschillen tussen beide bladwijzers.
- `Nog te factureren` = (Aantal - Aantal gefactureerd) x Kostprijs als dat verschil groter is dan 0, anders 0. De formule in
  silver (`nb_fct_aankoop`) is dezelfde als de DAX-kolom in het origineel.
- Verklaring die het meest waarschijnlijk is: tijdstip van de gegevens. Wordt een bestaand order verder gefactureerd of
  ontvangen, dan verandert het aantal open regels, terwijl het totaal van alle orders gelijk blijft (aantal en bedrag van
  de orderregels veranderen niet). Dat past bij "alle orders is gelijk". Op de pagina Verschillen Dashboard stond al
  1300 tegenover 1298 openstaande orders, met dezelfde verklaring.
- Tweede mogelijke oorzaak: afronding. Het filter vergelijkt exact met 0. Een rest van een kommagetal (bv. 0,0000001)
  telt als open. Het origineel rekende in DAX en Fabric rekent in Spark (double), dus zo'n rest kan in één van beide
  ontstaan en in het andere niet.

Actie: op hetzelfde moment (na een verversing van beide) de lijst openstaande regels uit beide rapporten exporteren
en per DocNr en regel vergelijken. Komen de verschillen door afronding, dan `nog_te_factureren` in silver afronden op
2 decimalen (en idem in het filter), na akkoord van de klant.

## Planning trappen (nok): eindtotaal klopt niet, ook niet in het origineel
- Pagina "Overzicht Planning Trappen", tabel `e855ad1455805e58cd2a`: taken uit Visual Planning naast de regels uit de
  middellijst, met `Sum(Middellijst[Aantal])`.
- Visual Planning en Middellijst hangen aan elkaar via het projectnummer (veel-op-veel, filter in beide richtingen).
  Elke rij is een combinatie van een taak en een regel van de middellijst. Het eindtotaal is daardoor niet de som van
  de rijen. Het telt de aantallen van alle middellijstregels van de getoonde projecten op, in verschillende
  eenheden (stuks, m², m). Dat getal betekent niets, ook niet in het origineel.

Voorstel: het eindtotaal van deze tabel uitzetten (opmaak, Totalen: uit). Dat is een kleine aanpassing aan het rapport,
die we pas doen na akkoord van de klant. Het origineel heeft dezelfde fout, dus het is geen verschil door de migratie.

## Workload (nok): "Te bespreken, ziet er stukken anders uit"
De pagina heeft vier grafieken en een slicer op productgroep. Door de migratie is er op vier plaatsen iets veranderd:
1. Welke projecten meetellen. In het origineel kwamen de projecten uit de tabel Projecten (Power Query) met de
   filter `Optelling <> 0` (backorder + resterende uren). Nu is dat ProjectenNAV met de vlag `is_workload_project`,
   met dezelfde filter, maar de resterende uren volgen nu de ene definitie van de voorziene uren (B15: budgetsleutel x
   kost, trap/trede uitgesloten behalve plaatsing). Daardoor vallen sommige projecten in of uit de lijst. Dat beïnvloedt
   "Opstarten per maand" en "Aantal projecten in uitvoering".
2. De 69 projecten die geen deelproject zijn maar naar een ander hoofdproject verwijzen (A2), herhaalden in het
   origineel de uren van dat hoofdproject (20.696 uren dubbel). Nu niet meer.
3. Slicer Productgroep: in het origineel stond die op de tabel Projecten. Die filterde de planning (Projectie Planning),
   maar niet de gepresteerde dagen, want de projectposten hingen niet aan Projecten. Nu staat de slicer op ProjectenNAV.
   Bij een keuze filtert hij ook "Gepresteerde dagen per maand", en de planning voor alle projecten van die
   productgroep, niet alleen de workload-projecten.
4. "Aantal Plaatsers/OA ingepland per maand" gebruikte de automatische datumhiërarchie van Projectie Planning; nu de
   Kalender (zelfde maanden en jaren, wel een andere tabel als as).

Actie: samen met de klant de pagina naast het origineel overlopen (met en zonder keuze in de slicer) en per grafiek
bepalen welk verschil overblijft. Moet de slicer zich gedragen zoals vroeger, dan de slicer zo instellen dat hij de
grafiek met gepresteerde dagen niet filtert (interacties) en in de planningsgrafiek de vlag is_workload_project
als filter toevoegen.

## Bankwaarborgen (ok, bladwijzers nok): foute filters, ook zo in het origineel
- Bladwijzer "zBankwaarborgen": de filters stonden op velden die ook in het originele model niet bestonden
  (Vorderingsstaten[StatusID], ProjectenNAV[Extra_Status_Hoofdproject], Klanten[Custom_Field_5]). Ze filterden in het
  origineel dus niets. Bij de migratie zijn ze verwijderd, zodat de bladwijzer zich gedraagt zoals vroeger
  (zie bladwijzers-wijzigingen.md).

Actie: de klant laten zeggen wat de bladwijzer moet tonen (vermoedelijk: alleen projecten met een bankwaarborg, en een
bepaalde status). Dan maken we de filters opnieuw op de juiste velden (bv. ProjectenNAV[Bankwaarborg],
ProjectenNAV[Extra Status Hoofdproject]).
