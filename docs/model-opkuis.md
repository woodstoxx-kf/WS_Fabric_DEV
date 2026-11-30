# Opkuis van het model voor Copilot (30/11/2026)

Technische opkuis van sm_Projectstatus, stap 2 van het voorstel 'Model klaarmaken voor Copilot'. Geen berekening verandert van uitkomst,
behalve dat delingen door nul nu leeg zijn in plaats van NaN of oneindig.

## Wat er gebeurd is

- **Kolommen verborgen** die nergens gebruikt worden (niet in visuals, filters, bladwijzers, berekeningen, relaties of beveiliging), en
  technische kolommen (sleutels, cmfrt-velden, Salesforce-velden `__c`, kleurkolommen, sorteerhulpen). Verborgen velden blijven werken
  in bestaande visuals en in DAX; in Fabric/Desktop kan je ze tonen via 'Verborgen items weergeven'. Zichtbaar maken = de regel
  `isHidden` bij de kolom weghalen.
- **Tabel 'Pagina Beveiliging' verborgen** (hulptabel voor de BUM-pagina's). De security_*-tabellen waren al verborgen.
- **Niet optellen** (summarizeBy none) voor nummers, codes, jaartallen, niveaus, leeftijden en termijnen: Copilot en nieuwe visuals
  tellen die niet meer op. Bestaande visuals gebruiken een expliciete aggregatie en veranderen niet.
- **DIVIDE** in plaats van `/` in 17 berekeningen waar de noemer 0 kan zijn (bv. Berekende marge PL toonde NaN bij projecten zonder
  nominale marge PL; nu leeg). Bewust anders dan het origineel.

Gebruiksanalyse: scratchpad-script model_gebruik.py (report-JSON incl. bladwijzers, DAX van measures, berekende kolommen en rollen,
relaties, sortByColumn). Aanname: wat nergens in die bronnen voorkomt, is voor gebruikers en Copilot overbodig; de klant kan via de
definitiepagina velden terug laten tonen.

## DIVIDE

- Bonusprojecten[Berekende marge PL2]
- Bonusprojecten[Berekende marge Verkoper2]
- Measures 1[Facturatie voor]
- Measures 1[Winstmarge]
- Measures 1[Budget Marge PL Initieel]
- Measures 1[Budget Marge PL Totaal]
- Measures 1[mFict%NC tot]
- Measures 1[Voortgang kosten]
- Measures 1[Voortgang]
- Measures 1[Berekende marge PL]
- Measures 1[Aandeel Eigen plaatsing %]
- ProjectenNAV[berekende marge verkoper]
- ProjectenNAV[Berekende aangepaste marge]
- ProjectenNAV[Aangepaste marge v2]
- ProjectenNAV[Gemiddelde Staffel]
- ProjectenNAV[Delta omzet sales %]
- ProjectPosten[Mobiliteit vs werkuren]

## Per tabel

### AankoopPosten
- verborgen (30): JobKey (technisch), BudgetKey (technisch), Middellijst, Bedrijf, Key, Openstaand Bedrag, Aantal Ontvangen niet Gefactureerd, Aantal Gefactureerd, Aantal Te Factureren, Openstaand Aantal, Middellijst Regelnr, Verkoopdocument, Vestiging, Identifier 1, Identifier 2, Regel, Leveranciersnr, Referentie, Verwachte ontvangstdatum, Betalingsconditie, Laatste ontvangst, Document Datum, Toegezegde ontvangstdatum, Document Bedrag, Meerwerk, VO Regel, Project Ref, Creatiedatum, Aantal te ontvangen, Bedrijf.1
- niet optellen (1): Middellijst Regelnr

### Artikelen
- verborgen (10): Bedrijf, Key, type, Kostprijs, Leverancier, Geblokkeerd, Datum Laatste wijziging, Logistieke Eenheid, systemModifiedBy, Gewijzigd Door

### Bewakingscodes
- verborgen (4): Name, BudgetKey (technisch), Template_Code, Totaling

### Bonusprojecten
- verborgen (116): Projectstatus, Marge NC, Verschil Marge, Marge PL hoofdproject, Key (technisch), Contactkey, Verkoperkey, Begindatum Hoofdproject, Einddatum Hoofdproject, Omschrijving Hoofdproject, Klant Hoofdproject, Contact Hoofdproject, Herstelling Hoofdproject, Commentaar VP, Omschrijving 2, Creatiedatum, Begindatum, Einddatum, StatusEN, Klantgroep, Productgroep, Klantnummer, Contactnummer, Werf Adres, Werf Stad, Werf Contact, Werf Postcode, Werf Land, Referentie klant, BTW Bedrijfsboekingsgroep, Hoofdproject, Deelproject, Niveau, Overdracht, Werfdoek, Facturatiemethode, Verrekening Meerwaarde, Extra status, MainKey, Datum Commercieel Afgesloten, Klantenbegeleider, Bankwaarborg, Aangepaste Marge, Marge zonder Comissie, Verkoper, is_rapport_project, is_bonus_project, is_workload_project, is_projectie_project, status_h, te_controleren, looptijd, contact_adres, contact_stad, contact_postcode, werf_provincie, marge_sales, opmerkingen_marge, opmerkingen_marge_pl, mail_epl, email_pl, binnenwerk, buitenwerk, combinatie, werfbezoek_nodig_vanaf, leidraad_kbg, afwerking_te_bepalen, aantal_subprojecten, spurl, nacalculatie_ok, aangepaste_marge_hoofdproject, projectencategorie, kleur_onvolledig, kleur_overdracht, kleur_contacteren, kleur_begindatum, kleur_afwerking_te_bepalen, kleur_bankwaarborg, kleur_ipl, kleur_verkoper, kleur_leidraad, begindatum_bron, einddatum_bron, omzet_gefactureerd, totaal_kosten_hoofdproject, backorder, nominale_marge_uitvoering, nominale_marge_sales, delta_orderentry_budget, te_factureren, voorziene_uren, gepresteerde_uren, resterende_uren, optelling, resterende_dagen2, niet_ingeplande_dagen, datum_opstart, datum_einde, maand_opstart, maand_einde, aantal_middellijsten, openstaand_saldo_klant, aandeel_eigen_plaatsing_pct, aandeel_eigen_plaatsing, gestart, peildatum, resterende_dagen, resterende_aantal_dagen, gepasseerde_dagen, verschil_marge_bonus, marge, maandnr_ca_hoofdproject (technisch), jaar_begindatum_hoofdproject, jaar_opstart, maandnr_opstart (technisch), maandnaam_opstart
- niet optellen (1): Niveau

### BudgetPosten
- verborgen (14): BudgetKey (technisch), Bedrijf, Hoofdproject, Budgetsleutel, Projectnummer, Document Nr, Type, Omschrijving 2, Meetstaat regel, Meetstaatpost, Boekingsdatum, Key (technisch), Deelproject, cmfrtJONo (technisch)

### Calculatie
- verborgen (16): Project, Bewakingscode, Lijn, Document, Type, Nummer, Omschrijving, Aantal, Kostprijs, Totale Kostprijs, Eenheidsprijs, Eenheid, Documentdatum, cmfrtJOLineType, Meetstaatlijn, Meetstaatpost

### Kalender
- verborgen (16): DateAsInteger, Monthnumber (technisch), YearMonthShort, MonthNameShort, DayOfWeekNumber, DayOfWeek, DayOfWeekShort, Quarter, YearQuarter, Datum DDMMYYY, YearMonthLink, is_feestdag, is_feestdag_verweerde_kleuren, is_weekend, is_werkdag, is_werkdag_verweerde_kleuren
- niet optellen (2): Year, DayOfWeekNumber

### Klanten
- verborgen (21): Custom_Field_8, Bedrijf, Naam, Adres, Stad, Telefoon, Kredietlimiet, Betalingsconditie, Verkoper, Land, Geblokkeerd, BTW Nummer, Postcode, Email, BTW Productgroep, Contact, GSM Nummer, Creatiedatum, Creatie door, Key, ContactKey

### Klantenposten
- verborgen (19): betalingstermijn, Open/Afgesloten, Dagen tot penaliteit, Bedrijf, Betalingsconditie, Entry, Klantnummer, Document Type, Omschrijving, Verkoopbedrag, Klantgroep, Productgroep, Verkoper, Documentdatum, Vooruitbetaling, DocumentKey, Betalingskey, KlantKey, peildatum
- niet optellen (3): betalingstermijn, Dagen tot penaliteit, Aanmaningsniveau

### Klantentevredenheid Submission
- verborgen (21): Id, OwnerId, IsDeleted, Name, CurrencyIsoCode, CreatedDate, CreatedById, LastModifiedDate, LastModifiedById, SystemModstamp, LastViewedDate, LastReferencedDate, Afspraak__c, Project__c (technisch), Email__c, klantentevredenheid_opmerkingen__c, klantentevredenheid_oplevering__c, klantentevredenheid_opvolging_contact__c, klantentevredenheid_opvolging_salesteam__c, klantentevredenheid_opvolging_project__c, Score__c (technisch)

### Middellijst
- verborgen (19): Creatiedatum, Projecttype, Deelproject, Hoofdproject, Extra Status, Projectomschrijving, Begindatum, Type, Eenheidsprijs, Totale verkoopprijs, Vestiging, Regelsoort, Status Project, Te verwerken aantal, Te verwerken aantal (Basis), Aantal (Basis), Leverancier, Meetstaatcode, Meetstaatlijn

### Offertecalculatie
- verborgen (9): Lijn, Lijnsoort, Nummer, Omschrijving, Aantal, Eenheidsprijs, Kostprijs, Optie/Variant, Bewakingscode

### Offertes
- verborgen (11): Bedrijf, Key, SalesKey, Klantnummer, orderdatm, Klantgroep, Contactnummer, Aanbesteding, Calculator, SF ID, systemCreatedBy

### Open goedkeuringsposten
- verborgen (35): amount, amountLCY, approvalCode, approvalType, availableCreditLimitLCY, currencyCode, dateTimeSentForApproval, delegationDateFormula, documentType, dueDate, entryNo, lastDateTimeModified, lastModifiedByUserID, limitType, recordIDToApprove, salespersPurchCode, senderID, sequenceNo, status, systemCreatedAt, systemCreatedBy, systemId, systemModifiedAt, systemModifiedBy, tableID, workflowStepInstanceID, comment, numberOfApprovedRequests, numberOfRejectedRequests, pendingApprovals, relatedToChange, ETag, omgeving, bedrijf, peildatum

### Opportunities SF KBG
- verborgen (29): Id (technisch), IsDeleted, AccountId, RecordTypeId, Description, IsWon, OwnerId, LastActivityDate, Job_No__c (technisch), Appartement_No__c, Parent_Opportunity__c, Type_Koper__c, KBG_afgerond__c (technisch), Type_Project__c, Aanmaak_klantnr_s_ok__c (technisch), Deadline_KBG__c (technisch), KBG_Opgestart__c (technisch), Kopers_te_contacteren_vanaf__c (technisch), Leidraad_OK__c (technisch), Nr_sjabloon_offerte__c, Projectleider_WXX_voorgesteld__c, Start_KBG__c (technisch), Datum_Afspraak__c (technisch), KBG_on_hold__c (technisch), Navision_Created_Date__c, Navision_Quote_ID__c (technisch), Total_Amount__c (technisch), Externe_KBG__c (technisch), Overdracht_KBG__c (technisch)

### Pagina Beveiliging
- tabel verborgen

### Productietermijn
- verborgen (6): Datum levering WXX, Leverdatum, Leverdatum verweerde kleuren, Datum Levering, Datum beschikbaar bij leverancier, peildatum
- niet optellen (1): Productietermijn in werkdagen

### ProjectPosten
- verborgen (16): JobKey (technisch), BudgetKey (technisch), Bedrijf, Hoofdproject, Projecttype, Productgroep, Artikelcategorie, Projectnummer, Omschrijving 1, Kostprijs, Product Boekingsgroep, Omschrijving 2, Leveranciersnaam, Leverancier, ItemKey, DocumentKey

### ProjectPosten (2)
- verborgen (23): JobKey, Bedrijf, Omschrijving, Hoofdproject, Projecttype, Productgroep, BudgetKey (technisch), Artikelcategorie, Document Nr, Type, Nummer, Omschrijving 1, Aantal, Kostprijs, Eenheid, Product Boekingsgroep, Bewakingscode, Omschrijving 2, Leveranciersnaam, Leverancier, ItemKey, DocumentKey, plaatser

### ProjectenNAV
- verborgen (60): Projectstatus, Marge NC, Verschil Marge, Extra EPL, Extra IPL, Voorziene Uren, Resterende dagen, Key (technisch), Contactkey, Verkoperkey, Email PL, Mail EPL, Contacten.Address, Contacten.City, Contacten.Post_Code, Looptijd, Kleur Onvolledig (technisch), Kleur Overdracht (technisch), Kleur Contacteren, Kleur Begindatum (technisch), Kleur Afwerking te bepalen (technisch), Kleur Bankwaarborg (technisch), Binnenwerk, Buitenwerk, Kleur IPL (technisch), Kleur Verkoper (technisch), Contact Hoofdproject, StatusEN, Contactnummer, Werf Contact, Referentie klant, BTW Bedrijfsboekingsgroep, Niveau, Werfdoek, Calculator, Facturatiemethode, Verrekening Meerwaarde, MainKey, Marge zonder Comissie, Kleur leidraad (technisch), is_rapport_project, is_bonus_project, is_projectie_project, begindatum_bron, einddatum_bron, omzet_gefactureerd, totaal_kosten_hoofdproject, backorder, optelling, datum_opstart, datum_einde, aandeel_eigen_plaatsing_pct, peildatum, verschil_marge_bonus, bum, bonus_bum, variabel_loon_calculator_deel_epl, nominale_marge_verkoper, maandnr_ca_hoofdproject (technisch), maandnr_opstart (technisch)
- niet optellen (10): Kleur Onvolledig, Kleur Overdracht, Kleur Contacteren, Kleur Begindatum, Kleur Afwerking te bepalen, Kleur Bankwaarborg, Kleur IPL, Kleur Verkoper, Niveau, Kleur leidraad

### Projectie Planning
- verborgen (4): taak_vp, pl, start_date, end_date

### Projectie Projecten
- verborgen (6): key, is_achterstallig, startdatum, stopdatum, aantal_dagen, peildatum

### Visual Planning
- verborgen (5): Event type, Projecttype, PL(Naam), Resource, Resource Group

### Vorderingsstaten
- verborgen (14): Bedrijf, Key (technisch), IPL, Hoofdproject, Volgnummer, Nummer, Versie, cmfrtMSCreditMemos, cmfrtMSInvoices, Project omschrijving, Geboekte factuur, PSKey, Boekingsdatum, peildatum
- niet optellen (4): Leeftijd, Doorlooptijd, Volgnummer, Nummer

### Woodstoxx Care
- verborgen (56): Document Link, Garantie WXX, Contact via, Type werk, Type houtsoort, Project- of factuurnummer, Email adres, Telefoonnummer, Adres project, Beschrijving aanvraag, Prioriteit, DBfact? oude klant?, email, Gerapporteerd op, Gekoppelde bestanden, Probleem geregistreerd door, mail, offerte maken?, Kleurlabel, Activum-id voor compliance, Uitgiftebron, Afbeeldingen, Verantwoordelijke, Klant gecontacteerd?, Datum laatste contact, Interventie ingepland?, Nr., Nieuw projectnummer, Id (technisch), Inhoudstype, Gewijzigd, Gemaakt door, Gewijzigd door, Versie, Bewerken, Type, Aantal onderliggende objecten, Aantal onderliggende mappen, Labelinstelling, Retentielabel, Retentielabel toegepast, Label is toegepast door, Item is een record, App gemaakt door, App gewijzigd door, Plaatsingsdatum, Taal, Stuur Mail, Kleur (technisch), Adres, Stad/Gemeente 2, Tel. nr, Beplanting zwembad/vijver, Houtsoort + oppervlakte, Bijlagen, peildatum
- niet optellen (2): Id, Kleur
