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
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
# Controle: welke kolommen verwachten de silver-notebooks (en het originele model) in bronze, en welke ontbreken?
import difflib
VERWACHT = {
    "Account": ["Id", "Name", "ParentId", "Woodstoxx_Contact_Number__c", "Woodstoxx_Customer_Number__c"],
    "cmfrtAPICalcSaveReduced": ["cmfrtCCCode", "cmfrtCCDescription", "cmfrtCCDirectUnitCost", "cmfrtCCJobTaskCode", "cmfrtCCLineNo", "cmfrtCCLineType", "cmfrtCCOptionVariant", "cmfrtCCQuantity", "cmfrtCCSourceCode", "cmfrtCCTotalAmount", "cmfrtCCTotalDirectCost", "cmfrtCCUnitPrice"],
    "cmfrtAPICustLedgerEntries": ["closedAtDate", "customerName", "customerNo", "description", "documentDate", "documentNo", "documentType", "dueDate", "entryNo", "globalDimension1Code", "globalDimension2Code", "lastIssuedReminderLevel", "messageToRecipient", "onHold", "open", "originalAmtLCY", "postingDate", "prepayment", "salesLCY", "salespersonCode", "userID"],
    "cmfrtAPICustomers": ["address", "blocked", "city", "cmfrtBACustomField5", "countryRegionCode", "creditLimitLCY", "eMail", "mobilePhoneNo", "name", "no", "paymentTermsCode", "phoneNo", "postCode", "primaryContactNo", "salespersonCode", "systemCreatedAt", "systemCreatedBy", "vatBusPostingGroup", "vatRegistrationNo"],
    "cmfrtAPIDetailedCustLedgers": ["custLedgerEntryNo", "amountLCY"],
    "cmfrtAPIItemCategories": ["code", "parentCategory"],
    "cmfrtAPIItemLedgerEntries": ["itemNo", "quantity"],
    "cmfrtAPIItems": ["baseUnitOfMeasure", "blocked", "cmfrtBACalculationCost", "cmfrtBAHandleType", "description", "description2", "itemCategoryCode", "itemCategoryId", "lastDateModified", "no", "salesUnitOfMeasure", "systemModifiedBy", "type", "unitCost", "unitPrice", "vendorNo"],
    "cmfrtAPIJobExtended": ["billToName", "cmfrtBACustomField12", "cmfrtBAProjectLeader", "cmfrtJOMainJobNo", "cmfrtJOProjectType", "cmfrtJOSubjob", "creationDate", "description", "no", "personResponsible", "startingDate"],
    "cmfrtAPIJobLedgerEntries": ["cmfrtJOSourceName", "cmfrtJOSourceNo", "description", "description2", "documentNo", "entryType", "genProdPostingGroup", "jobNo", "jobTaskNo", "no", "postingDate", "quantity", "totalCostLCY", "totalPriceLCY", "type", "unitCostLCY", "unitOfMeasureCode"],
    "cmfrtAPIJobMeasureStates": ["cmfrtMSJobNo", "cmfrtMSLineNo", "cmfrtMSLineType", "cmfrtMSMSCode", "cmfrtMSMargin", "cmfrtMSNatureOfContract", "cmfrtMSOption", "cmfrtMSQuantity", "cmfrtMSQuoteNo", "cmfrtMSTotalCost", "cmfrtMSTotalPrice", "cmfrtMSUnitCost", "cmfrtMSUnitOfMeasureCode", "cmfrtMSUnitPrice"],
    "cmfrtAPIJobPlanningLinesCalcExt": ["cmfrtJODescription", "cmfrtJODescription2", "cmfrtJODocumentDate", "cmfrtJODocumentNo", "cmfrtJOJobNo", "cmfrtJOJobTaskNo", "cmfrtJOLineNo", "cmfrtJOLineType", "cmfrtJONo", "cmfrtJOQuantity", "cmfrtJOSourceType", "cmfrtJOTotalCostLCY", "cmfrtJOTotalPriceLCY", "cmfrtJOType", "cmfrtJOUnitCostLCY", "cmfrtJOUnitOfMeasureCode", "cmfrtJOUnitPriceLCY", "cmfrtMSMeasureStatLineNo", "cmfrtMSMeasureStateID", "systemCreatedAt"],
    "cmfrtAPIJobTasks": ["description", "jobNo", "jobTaskNo", "totaling"],
    "cmfrtAPIProgressStateVersions": ["cmfrtMSAmount", "cmfrtMSCreationDate", "cmfrtMSCreditMemos", "cmfrtMSCustomField1", "cmfrtMSInvoices", "cmfrtMSJobDescription", "cmfrtMSJobNo", "cmfrtMSPeriodEnd", "cmfrtMSPeriodEntryNo", "cmfrtMSPeriodStart", "cmfrtMSPostedInvoices", "cmfrtMSProgressStateNo", "cmfrtMSStatus", "cmfrtMSVersionNo"],
    "cmfrtAPIPurchaseHeaders": ["buyFromVendorName", "buyFromVendorNo", "cmfrtBACustomField1", "cmfrtBACustomField3", "cmfrtBACustomField4", "cmfrtFIAmountExclusiveVAT", "documentDate", "expectedReceiptDate", "lastReceivingNo", "no", "paymentTermsCode", "postingDate", "promisedReceiptDate", "systemCreatedAt", "systemCreatedBy", "yourReference"],
    "cmfrtAPIPurchaseLines": ["amount", "cmfrtBACustomField1", "cmfrtJOID1", "cmfrtJOID2", "completelyReceived", "description", "description2", "directUnitCost", "documentNo", "documentType", "itemReferenceUnitOfMeasure", "jobNo", "jobPlanningLineNo", "jobTaskNo", "lineNo", "locationCode", "no", "outstandingAmountLCY", "outstandingQtyBase", "qtyInvoicedBase", "qtyRcdNotInvoicedBase", "qtyReceivedBase", "qtyToInvoiceBase", "qtyToReceiveBase", "quantity"],
    "cmfrtAPIResources": ["baseUnitOfMeasure", "cmfrtBACustomField1", "cmfrtBACustomField2", "cmfrtBAEmailAddress", "directUnitCost", "genProdPostingGroup", "name", "no", "resourceGroupNo", "type", "unitCost", "vatProdPostingGroup"],
    "cmfrtAPISalesCrMemoHeaders": ["no", "paymentTermsCode", "postingDate", "cmfrtBAJobNo", "cmfrtMSProgressStateNo", "cmfrtMSPeriodEntryNo", "cmfrtMSVersionNo"],
    "cmfrtAPISalesInvoiceHeaders": ["no", "paymentTermsCode", "postingDate", "cmfrtBAJobNo", "cmfrtMSProgressStateNo", "cmfrtMSPeriodEntryNo", "cmfrtMSVersionNo"],
    "cmfrtapiwdsApprovalEntrys": ["amount", "amountLCY", "approvalCode", "approvalType", "approverID", "availableCreditLimitLCY", "currencyCode", "dateTimeSentForApproval", "delegationDateFormula", "documentNo", "documentType", "dueDate", "entryNo", "lastDateTimeModified", "lastModifiedByUserID", "limitType", "recordIDToApprove", "salespersPurchCode", "senderID", "sequenceNo", "status", "systemCreatedAt", "systemCreatedBy", "systemId", "systemModifiedAt", "systemModifiedBy", "tableID", "workflowStepInstanceID", "comment", "numberOfApprovedRequests", "numberOfRejectedRequests", "pendingApprovals", "relatedToChange", "ETag"],
    "cmfrtWDSContacts": ["address", "city", "cmfrtWDSSFAccountID", "cmfrtWDSSFID", "companyName", "name", "no", "postCode"],
    "cmfrtWDSJobExtended": ["cmfrtBACustomField1", "cmfrtBACustomField10", "cmfrtBACustomField12", "cmfrtBACustomField13", "cmfrtBACustomField15", "cmfrtBACustomField2", "cmfrtBACustomField3", "cmfrtBACustomField4", "cmfrtBACustomField5", "cmfrtBACustomField6", "cmfrtBACustomField7", "cmfrtBACustomField8", "cmfrtBACustomField9", "cmfrtBAProjectLeaderName", "cmfrtJOJobLevel", "cmfrtJOMainJobNo", "cmfrtJOProjectType", "cmfrtJOSubjob", "cmfrtJOVATBusPostGroup", "cmfrtWDSClosingDate", "cmfrtWDSCustomerSupport", "cmfrtWDSGuarantee", "cmfrtWDSMargin", "cmfrtWDSMarginRemarks", "cmfrtWDSMarginRemarksPL", "cmfrtWDSMarginwithoutcommiss", "cmfrtWDSOrderentrySales", "cmfrtWDSSalesPersonCode", "creationDate", "description", "description2", "endingDate", "globalDimension1Code", "globalDimension2Code", "no", "personResponsible", "sellToContactNo", "sellToCustomerName", "sellToCustomerNo", "shipToAddress", "shipToCity", "shipToContact", "shipToCountryRegionCode", "shipToPostCode", "startingDate", "status", "yourReference"],
    "cmfrtWDSJobPlanningLines": ["cmfrtBACustomField3", "cmfrtJOHandleType", "cmfrtJOID1", "cmfrtJOID2", "cmfrtJOStatus", "cmfrtJOVendorNo", "cmfrtMSMeasureStatLineNo", "cmfrtMSMeasureStateID", "cmfrtWDSApprovedDate", "description", "description2", "documentNo", "jobNo", "jobTaskNo", "lineNo", "lineType", "locationCode", "no", "planningDate", "qtyPosted", "quantity", "quantityBase", "remainingQty", "remainingQtyBase", "status", "systemCreatedAt", "totalCostLCY", "totalPriceLCY", "type", "unitCostLCY", "unitOfMeasureCode", "unitPriceLCY"],
    "cmfrtWDSSalesHeaders": ["billToContactNo", "billToCustomerNo", "billToName", "cmfrtBACustomField11", "cmfrtBACustomField6", "cmfrtBACustomField7", "cmfrtBAJobNo", "cmfrtBAQuoteStatus", "cmfrtWDSSFID", "documentDate", "documentType", "no", "orderDate", "salespersonCode", "shortcutDimension1Code", "shortcutDimension2Code", "systemCreatedAt", "systemCreatedBy"],
    "Klantentevredenheid Submission": ["Id", "OwnerId", "IsDeleted", "Name", "CurrencyIsoCode", "CreatedDate", "CreatedById", "LastModifiedDate", "LastModifiedById", "SystemModstamp", "LastViewedDate", "LastReferencedDate", "Afspraak__c", "Project__c", "Email__c", "klantentevredenheid_opmerkingen__c", "klantentevredenheid_oplevering__c", "klantentevredenheid_opvolging_contact__c", "klantentevredenheid_opvolging_salesteam__c", "klantentevredenheid_opvolging_project__c", "Score__c"],
    "Opportunity": ["Id", "IsDeleted", "AccountId", "RecordTypeId", "Name", "Description", "StageName", "IsClosed", "IsWon", "OwnerId", "LastActivityDate", "Job_No__c", "Appartement_No__c", "Datum_Afspraak__c", "Parent_Opportunity__c", "mw__c", "Type_Koper__c", "Externe_KBG__c", "Leidraad_OK__c", "Aanmaak_klantnr_s_ok__c", "Nr_sjabloon_offerte__c", "KBG_afgerond__c", "Type_Project__c", "Deadline_KBG__c", "KBG_Opgestart__c", "Kopers_te_contacteren_vanaf__c", "Overdracht_KBG__c", "Projectleider_WXX_voorgesteld__c", "Start_KBG__c", "KBG_on_hold__c"],
    "Opportunity Field History": ["Id", "OpportunityId", "Field", "NewValue", "CreatedDate"],
    "PBI_Users": ["User_Security_ID", "User_Name", "Full_Name"],
    "Quote": ["Id", "OpportunityId", "CreatedDate", "Status", "Navision_Created_Date__c", "Navision_Quote_ID__c", "Net_Amount__c"],
    "vp_planning_werk": ["Start date", "End date", "PL", "Resource", "Taak", "Projectnr"],
    "vp_visual_planning": ["Start date", "End date", "Event type", "Taaknaam", "Projectnr", "Projecttype", "Ref", "PL(Naam)", "Resource", "Resource Naam", "Resource Group", "Note"],
    "Woodstoxx Onderhoud": ["O-Nummer", "Titel"],
    "xl_feestdagen": ["Feestdagen", "Feestdagen verweerde kleuren"],
    "xl_productietermijn": ["Afwerking", "Productietermijn in werkdagen", "Datum levering WXX", "Datum beschikbaar bij leverancier"],
}

bestaande = {t.name.lower(): t.name for t in spark.catalog.listTables("lh_bronze.bronze")}
problemen = 0
for tabel, kolommen in VERWACHT.items():
    if tabel.lower() not in bestaande:
        print(f"TABEL ONTBREEKT: {tabel}")
        problemen += 1
        continue
    echt = spark.read.table(f"lh_bronze.bronze.`{bestaande[tabel.lower()]}`").columns
    echt_lc = {c.lower() for c in echt}
    ontbrekend = [k for k in kolommen if k.lower() not in echt_lc]
    if ontbrekend:
        problemen += 1
        print(f"{tabel} ({len(echt)} kolommen in bronze) mist {len(ontbrekend)}:")
        for k in ontbrekend:
            print(f"    {k:40s} lijkt op: {difflib.get_close_matches(k, echt, n=3, cutoff=0.5)}")
print(f"Klaar: {problemen} tabel(len) met problemen van de {len(VERWACHT)} gecontroleerd.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle SharePoint: kolomnamen in bronze voor Woodstoxx Care en Woodstoxx Onderhoud,
# en welke kolommen van care_tickets (nb_care_tickets) daardoor leeg zouden blijven.
VERWACHT_IN_CARE_TICKETS = ["C-nummer", "Status", "Probleem", "Document Link", "stad/gemeente", "Garantie WXX", "Contact via", "Type werk", "Type houtsoort", "Project- of factuurnummer", "Naam klant", "Email adres", "Telefoonnummer", "Adres project", "Type aanvraag", "Beschrijving aanvraag", "Prioriteit", "DBfact? oude klant?", "Toegewezen aan", "email", "Gerapporteerd op", "Gekoppelde bestanden", "Probleem geregistreerd door", "mail", "offerte maken?", "Kleurlabel", "Activum-id voor compliance", "Uitgiftebron", "Afbeeldingen", "Verantwoordelijke", "Klant gecontacteerd?", "Datum laatste contact", "Interventie ingepland?", "Datum interventie", "Nr.", "Nieuw projectnummer", "Id", "Inhoudstype", "Gewijzigd", "Gemaakt", "Gemaakt door", "Gewijzigd door", "Versie", "Bewerken", "Type", "Aantal onderliggende objecten", "Aantal onderliggende mappen", "Labelinstelling", "Retentielabel", "Retentielabel toegepast", "Label is toegepast door", "Item is een record", "App gemaakt door", "App gewijzigd door", "Plaatsingsdatum", "Taal", "Stuur Mail", "Adres", "Stad/Gemeente 2", "Tel. nr", "Beplanting zwembad/vijver", "Houtsoort + oppervlakte", "Bijlagen"]
# Onderhoud wordt vóór de samenvoeging hernoemd (O-Nummer -> C-nummer, Titel -> Probleem, Stad/Gemeente -> Stad/Gemeente 2)
HERNOEMD = {"O-Nummer": "C-nummer", "Titel": "Probleem", "Stad/Gemeente": "Stad/Gemeente 2"}

care = spark.read.table("lh_bronze.bronze.`Woodstoxx Care`").columns
onderhoud = spark.read.table("lh_bronze.bronze.`Woodstoxx Onderhoud`").columns
print("Woodstoxx Care      (" + str(len(care)) + "):", sorted(care))
print()
print("Woodstoxx Onderhoud (" + str(len(onderhoud)) + "):", sorted(onderhoud))
print()
beschikbaar = set(care) | {HERNOEMD.get(c, c) for c in onderhoud} | {"Type aanvraag"}
leeg = [k for k in VERWACHT_IN_CARE_TICKETS if k not in beschikbaar]
print(f"Kolommen van care_tickets zonder bron ({len(leeg)} van {len(VERWACHT_IN_CARE_TICKETS)}):")
for k in leeg:
    print("   ", k)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle silver: rijen, dubbele sleutels, lege velden + specifieke risico's en vergelijkingstotalen.
from pyspark.sql import functions as F

S = "lh_silver.silver."
# tabel: (unieke sleutel(s), kolommen die gevuld horen te zijn)
SPEC = {
    "dim_user": (['user_security_id'], ['full_name']),
    "dim_subproject_map": (['key'], ['hoofdproject']),
    "dim_hoofdproject": (['key'], []),
    "dim_aantal_projecten_kbg": (['hoofdproject'], ['budgetsleutel']),
    "dim_artikel": (['key'], ['artikelcategorie', 'voorraad']),
    "dim_artikel_categorie": (['item_key'], []),
    "dim_bewakingscode": (['budget_key'], ['budgetpost']),
    "dim_contact": (['ContactKey'], []),
    "dim_klant": (['key'], ['klantnaam']),
    "dim_offerte": (['key'], ['creatie_door']),
    "dim_resource": (['resource_key'], []),
    "verkoopfacturen": (['key'], ['payment_terms_code']),
    "verkoopfacturen_2": (['ps_key'], ['posting_date']),
    "fct_projectpost": ([], ['hoofdproject', 'boekingsdatum', 'productgroep']),
    "fct_budgetpost": ([], ['hoofdproject']),
    "fct_calculatie": ([], ['project']),
    "fct_middellijst": ([], ['hoofdproject', 'productgroep']),
    "fct_aankoop": ([], ['boekingsdatum']),
    "fct_klantenpost": (['entry'], ['betalingsconditie', 'resterend_bedrag']),
    "fct_vorderingsstaat": (['ps_key'], ['hoofdproject', 'boekingsdatum']),
    "fct_meetstaat": ([], []),
    "fct_offertecalculatie": ([], []),
    "fct_open_goedkeuring": (['entry_no'], []),
    "care_tickets": ([], ['c_nummer', 'probleem', 'status']),
    "sf_opportunity_kbg": (['Id'], ['date_closed']),
    "fact_klantentevredenheid": (['Id'], []),
    "productietermijn": (['afwerking'], ['productietermijn_in_werkdagen']),
    "feestdagen": ([], ['datum']),
    "planning_werk": ([], ['start_date', 'end_date']),
    "visual_planning": ([], ['start_date', 'end_date']),
    "pagina_beveiliging": ([], []),
    "projectie_v2_index": (['index'], []),
}

print(f"{'tabel':28s} {'rijen':>9s}  opmerkingen")
for tabel, (uniek, gevuld) in SPEC.items():
    try:
        df = spark.read.table(S + tabel)
        n = df.count()
        opm = []
        if n == 0:
            opm.append("LEEG")
        if uniek and n:
            dubbel = df.groupBy(*uniek).count().filter("count > 1").count()
            if dubbel:
                opm.append(f"{dubbel} dubbele {'+'.join(uniek)}")
        for k in gevuld:
            leeg = df.filter(F.col(k).isNull()).count()
            if leeg:
                opm.append(f"{k} leeg: {leeg} ({100 * leeg / n:.1f}%)")
        print(f"{tabel:28s} {n:9d}  {'; '.join(opm) or 'ok'}")
    except Exception as e:
        print(f"{tabel:28s} {'FOUT':>9s}  {str(e).splitlines()[0][:150]}")

print()
print("--- Specifieke controles")
care = spark.read.table(S + "care_tickets")
print("care_tickets per type_aanvraag (probleem leeg, toegewezen_aan leeg):")
(care.groupBy("type_aanvraag")
     .agg(F.count(F.lit(1)).alias("rijen"),
          F.sum(F.col("probleem").isNull().cast("int")).alias("probleem_leeg"),
          F.sum(F.col("toegewezen_aan").isNull().cast("int")).alias("toegewezen_aan_leeg"))
     .show(truncate=False))
print("feestdagen per soort:")
spark.read.table(S + "feestdagen").groupBy("soort").count().show()

print("--- B6: waarden van Extra Status (cmfrtBACustomField12) in BC; let op hoofdletters bij 12-VERLOREN")
(spark.read.table("lh_bronze.bronze.cmfrtWDSJobExtended")
     .groupBy(F.col("cmfrtBACustomField12").alias("extra_status")).count()
     .orderBy("extra_status").show(50, truncate=False))

print("--- Vergelijkingstotalen (te vergelijken met het huidige Power BI-rapport)")
pp = spark.read.table(S + "fct_projectpost")
print("Projectposten per jaar: aantal, totale kosten, omzet (boekingssoort Sale):")
(pp.groupBy(F.year("boekingsdatum").alias("jaar"))
   .agg(F.count(F.lit(1)).alias("posten"),
        F.round(F.sum("totale_kosten"), 2).alias("totale_kosten"),
        F.round(F.sum(F.when(F.col("boekingssoort") == "Sale", F.col("totale_omzet"))), 2).alias("omzet"))
   .orderBy("jaar").show(20))
kp = spark.read.table(S + "fct_klantenpost")
print("Klantenposten open: aantal en resterend bedrag:")
(kp.filter(F.col("open") == True)
   .agg(F.count(F.lit(1)).alias("open_posten"), F.round(F.sum("resterend_bedrag"), 2).alias("resterend_bedrag"))
   .show())
print("Aantal hoofdprojecten (dim_hoofdproject):", spark.read.table(S + "dim_hoofdproject").count())



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle dim_project: dezelfde tellingen als de DAX-query's op het originele model (ProjectenNAV = is_rapport_project).
from pyspark.sql import functions as F
d = spark.read.table("lh_silver.silver.dim_project")
r = d.filter("is_rapport_project")
print("ProjectenNAV (is_rapport_project):", r.count())
print("Bonusprojecten (is_bonus_project):", d.filter("is_bonus_project").count())
print("is_workload_project (voor Optelling<>0):", d.filter("is_workload_project").count())
print("is_projectie_project (voor Optelling<>0):", d.filter("is_projectie_project").count())
print("hoofdprojecten in rapport:", r.filter(F.col("deelproject") == False).count())
print("met afwerking te bepalen:", r.filter("kleur_afwerking_te_bepalen = 1").count())
print("met email_pl:", r.filter(F.col("email_pl").isNotNull()).count())
for kol in ("status", "te_controleren", "werf_provincie", "combinatie", "status_h"):
    print(f"--- {kol}")
    r.groupBy(kol).count().orderBy(F.desc("count")).show(40, truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle 2 voor dim_project: email_pl, combinatie per EPL, Prior-projecten en dubbele resources
from pyspark.sql import functions as F

p = spark.read.table("lh_silver.silver.dim_project").filter("is_rapport_project")
res = spark.read.table("lh_silver.silver.dim_resource")

print("--- email_pl / epl")
p.select(
    F.sum(F.when(F.col("epl").isNull() | (F.trim("epl") == ""), 1).otherwise(0)).alias("epl_leeg"),
    F.sum(F.when(F.col("email_pl").isNull(), 1).otherwise(0)).alias("email_null"),
    F.sum(F.when(F.trim("email_pl") == "", 1).otherwise(0)).alias("email_lege_tekst"),
    F.sum(F.when(F.trim("email_pl") != "", 1).otherwise(0)).alias("email_gevuld"),
).show()

print("--- combinatie per EPL")
(p.groupBy("epl", "binnenwerk", "buitenwerk", "combinatie").count()
  .orderBy("epl", "combinatie").show(100, truncate=False))

print("--- Prior-projecten")
(p.filter(F.col("te_controleren") == "Prior")
  .select("projectnummer", "hoofdproject", "deelproject", "status_hoofdproject", "overdracht", "extra_status", "leidraad_kbg")
  .orderBy("projectnummer").show(50, truncate=False))
print("--- overdracht = PRIOR (alle rapportprojecten) per status_hoofdproject / deelproject")
(p.filter(F.upper(F.trim("overdracht")) == "PRIOR")
  .groupBy("status_hoofdproject", "deelproject", "te_controleren").count().show(truncate=False))

print("--- resources met dezelfde naam (lege naam inbegrepen)")
(res.groupBy("resource_naam")
    .agg(F.count("*").alias("n"), F.collect_set("binnenwerk").alias("binnenwerk"),
         F.collect_set("buitenwerk").alias("buitenwerk"), F.collect_set("e_mail").alias("e_mail"))
    .filter("n > 1 or resource_naam is null or trim(resource_naam) = ''")
    .show(50, truncate=False))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle gold dim_project: dezelfde uitsplitsingen als de referentiequeries op het origineel (cache 20/11)
from pyspark.sql import functions as F

g = spark.read.table("lh_gold.projectstatus.dim_project")
r = g.filter("is_rapport_project")

print("--- hoofdprojecten (deelproject = false) per status_hoofdproject")
(r.filter(F.col("deelproject") == F.lit(False))
  .groupBy("status_hoofdproject")
  .agg(F.count("*").alias("n"),
       F.round(F.sum("budget"), 0).alias("budget"),
       F.round(F.sum("nominale_marge_pl"), 0).alias("nom_pl"),
       F.round(F.sum("nominale_marge_sales"), 0).alias("nom_sales"),
       F.round(F.sum("te_factureren"), 0).alias("te_fact"),
       F.round(F.sum("voorziene_uren"), 0).alias("voorz"),
       F.round(F.sum("gepresteerde_uren"), 0).alias("gepr"),
       F.round(F.sum("resterende_uren"), 0).alias("rest"),
       F.sum("aantal_middellijsten").alias("midl"),
       F.round(F.avg("marge_nc"), 4).alias("marge_nc_gem"))
  .orderBy("status_hoofdproject").show(truncate=False))

print("--- gestart"); r.groupBy("gestart").count().orderBy("gestart").show(truncate=False)
print("--- aandeel_eigen_plaatsing"); r.groupBy("aandeel_eigen_plaatsing").count().orderBy("aandeel_eigen_plaatsing").show()

print("--- totalen")
g.select(
    F.sum(F.col("is_workload_project").cast("int")).alias("workload"),
    F.sum(F.col("is_projectie_project").cast("int")).alias("projectie"),
).show()
r.select(
    F.round(F.sum("delta_orderentry_budget"), 0).alias("delta_ob"),
    F.round(F.sum("nominale_marge_uitvoering"), 0).alias("nom_uitv"),
    F.round(F.sum("resterende_dagen2"), 0).alias("rest_d2"),
    F.round(F.sum("niet_ingeplande_dagen"), 0).alias("niet_ingepland"),
    F.round(F.sum("openstaand_saldo_klant"), 0).alias("saldo_klant"),
    F.sum(F.when(F.col("gepasseerde_dagen") != 0, 1).otherwise(0)).alias("gepass_n"),
).show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Controle bonus in gold dim_project, zelfde uitsplitsing als de referentie uit het origineel (Bonusprojecten, cache 20/11)
from pyspark.sql import functions as F

g = spark.read.table("lh_gold.projectstatus.dim_project")
b = g.filter("is_bonus_project")

print("--- per jaar Datum CA hoofdproject (is_bonus_project)")
(b.groupBy(F.year("datum_ca_hoofdproject").alias("jaar"))
  .agg(F.count("*").alias("n"),
       *[F.round(F.sum(c), 0).alias(c) for c in ("bonus_epl", "bonus_ipl", "extra_epl", "extra_ipl", "bonus_bum")],
       F.round(F.sum("nominale_marge_pl") / F.sum(F.when(F.col("nominale_marge_pl") != 0, F.col("budget"))), 4).alias("marge_pl2"),
       F.round(F.sum("nominale_marge_verkoper") / F.sum(F.when(F.col("nominale_marge_verkoper") != 0, F.col("omzet_sales"))), 4).alias("marge_verk2"))
  .orderBy("jaar").show(truncate=False))

print("--- BUM"); b.groupBy("bum").agg(F.count("*").alias("n"), F.round(F.sum("bonus_bum"), 0).alias("bonus_bum")).show()
print("--- variabel loon calculator - deel EPL"); b.select(F.round(F.sum("variabel_loon_calculator_deel_epl"), 0).alias("totaal")).show()
print("--- verschil_marge_bonus <> verschil_marge (verwacht alleen rijen met een INTERN-hoofdproject)")
(b.filter(~F.col("verschil_marge_bonus").eqNullSafe(F.col("verschil_marge")))
  .groupBy("project_type_hoofdproject").count().show())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
