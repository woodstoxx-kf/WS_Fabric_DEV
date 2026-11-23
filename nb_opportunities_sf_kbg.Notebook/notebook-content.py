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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Opportunities SF KBG'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel:
#   tabel 'Opportunities SF KBG' + helpers 'Opportunities SF', 'Opportunities SF closing', 'Quotes SF'
# Bron  : Opportunity, Opportunity Field History, Quote
# Doel  : Silver-tabel sf_opportunity_kbg
#
# Mapping modelnaam -> deltakolom (kolommen met spaties):
#   Meerwaarde SF -> meerwaarde_sf
#   Date Closed   -> date_closed
#   Url BC        -> url_bc
#   Offerte Status -> offerte_status
#   overige kolommen behouden hun naam
#
# DAX berekende kolommen in tabel Opportunities SF KBG: geen (enkel DAX-measures, die buiten dit notebook vallen).
# TODO: Date Closed is in M 'type date' en in het model dateTime; hier date (zonder tijd) als timestamp bewaard.
# TODO: Quote-kolom Total_Amount__c in het model is in M een hernoeming van Net_Amount__c.

from pyspark.sql import functions as F
from pyspark.sql.window import Window

TARGET_TABLE = "lh_silver.silver.sf_opportunity_kbg"

RT_KBG = "0125I000000l1DRQAY"        # RecordType van de KBG-opportunities
RT_PARENT = "0125I000000LjU2QAK"     # RecordType filter in helper 'Opportunities SF'

opp = spark.read.table("lh_bronze.bronze.Opportunity")
hist = spark.read.table("lh_bronze.bronze.`Opportunity Field History`")
quote = spark.read.table("lh_bronze.bronze.Quote")

# M ('Opportunities SF closing'): filter Field = StageName en NewValue in (Closed Lost, Closed Won),
# sorteer CreatedDate desc, Table.Distinct op OpportunityId -> laatste stagewissel via row_number
w_closing = Window.partitionBy("OpportunityId").orderBy(F.col("CreatedDate").desc_nulls_last(), F.col("Id").desc())
closing = (
    hist
    .filter((F.col("Field") == "StageName") & F.col("NewValue").isin("Closed Lost", "Closed Won"))
    .withColumn("rn", F.row_number().over(w_closing))
    .filter("rn = 1")
    .select(F.col("OpportunityId").alias("c_OpportunityId"), F.col("CreatedDate").alias("c_CreatedDate"))
)

# M ('Opportunities SF'): enkel parent-velden nodig voor de KBG-tabel; filter RecordTypeId
parent = (
    opp
    .filter(F.col("RecordTypeId") == RT_PARENT)
    .select(
        F.col("Id").alias("p_Id"),
        "Leidraad_OK__c", "Aanmaak_klantnr_s_ok__c", "Nr_sjabloon_offerte__c", "KBG_afgerond__c",
        "Type_Project__c", "Deadline_KBG__c", "KBG_Opgestart__c", "Kopers_te_contacteren_vanaf__c",
        "Overdracht_KBG__c", "Projectleider_WXX_voorgesteld__c", "Start_KBG__c", "KBG_on_hold__c",
    )
)

# M ('Quotes SF'): sorteer Navision_Created_Date__c desc, CreatedDate desc, Table.Distinct op OpportunityId
# -> laatste quote per opportunity via row_number (null staat in M onderaan bij desc)
w_quote = Window.partitionBy("OpportunityId").orderBy(
    F.col("Navision_Created_Date__c").desc_nulls_last(),
    F.col("CreatedDate").desc_nulls_last(),
    F.col("Id").desc(),
)
last_quote = (
    quote
    .withColumn("rn", F.row_number().over(w_quote))
    .filter("rn = 1")
    .select(
        F.col("OpportunityId").alias("q_OpportunityId"),
        F.col("Navision_Created_Date__c").alias("q_Navision_Created_Date__c"),
        F.col("Navision_Quote_ID__c").alias("q_Navision_Quote_ID__c"),
        F.col("Net_Amount__c").alias("q_Total_Amount__c"),        # M: Net_Amount__c -> Total_Amount__c
        F.col("Status").alias("q_Status"),
        # M: Table.AddColumn 'URL BC' (concat geeft null als Navision_Quote_ID__c null is, zoals M)
        F.concat(
            F.lit("https://businesscentral.dynamics.com/7552929b-671b-48ac-9381-c04bd1f931e7/Woodstoxx_Live/"
                  "?company=Woodstoxx&page=41&mode=View&filter='No.' IS '"),
            F.col("Navision_Quote_ID__c"),
            F.lit("'"),
        ).alias("q_URL_BC"),
    )
)

kbg = (
    opp
    # M: Table.SelectRows(RecordTypeId = KBG) + Table.SelectColumns
    .filter(F.col("RecordTypeId") == RT_KBG)
    .select(
        "Id", "IsDeleted", "AccountId", "RecordTypeId", "Name", "Description", "StageName", "IsClosed", "IsWon",
        "OwnerId", "LastActivityDate", "Job_No__c", "Appartement_No__c", "Datum_Afspraak__c",
        "Parent_Opportunity__c",
        F.col("mw__c").alias("meerwaarde_sf"),   # M: RenameColumns mw__c -> Meerwaarde SF
        "Type_Koper__c", "Externe_KBG__c",
    )
    # M: NestedJoin op Id = closing.OpportunityId + expand CreatedDate -> Date Closed (type date)
    .join(closing, F.col("Id") == F.col("c_OpportunityId"), "left")
    .withColumn("date_closed", F.to_date("c_CreatedDate").cast("timestamp"))
    # M: NestedJoin op Parent_Opportunity__c = Opportunities SF.Id + expand parent-velden
    .join(parent, F.col("Parent_Opportunity__c") == F.col("p_Id"), "left")
    # M: AddColumn url (null als Parent_Opportunity__c null)
    .withColumn("url", F.concat(F.lit("https://woodstoxx.lightning.force.com/lightning/r/Opportunity/"),
                                F.col("Parent_Opportunity__c"), F.lit("/view")))
    # M: NestedJoin op Id = Quotes SF.OpportunityId + expand quote-velden
    .join(last_quote, F.col("Id") == F.col("q_OpportunityId"), "left")
)

# Kolomvolgorde en types zoals in het model
silver = kbg.select(
    F.col("Id").cast("string").alias("Id"),
    F.col("IsDeleted").cast("boolean").alias("IsDeleted"),
    F.col("AccountId").cast("string").alias("AccountId"),
    F.col("RecordTypeId").cast("string").alias("RecordTypeId"),
    F.col("Name").cast("string").alias("Name"),
    F.col("Description").cast("string").alias("Description"),
    F.col("StageName").cast("string").alias("StageName"),
    F.col("IsClosed").cast("boolean").alias("IsClosed"),
    F.col("IsWon").cast("boolean").alias("IsWon"),
    F.col("OwnerId").cast("string").alias("OwnerId"),
    F.col("LastActivityDate").cast("timestamp").alias("LastActivityDate"),
    F.col("Job_No__c").cast("string").alias("Job_No__c"),
    F.col("Appartement_No__c").cast("string").alias("Appartement_No__c"),
    F.col("Parent_Opportunity__c").cast("string").alias("Parent_Opportunity__c"),
    F.col("meerwaarde_sf").cast("double").alias("meerwaarde_sf"),
    F.col("Type_Koper__c").cast("string").alias("Type_Koper__c"),
    F.col("date_closed").cast("timestamp").alias("date_closed"),
    F.col("KBG_afgerond__c").cast("boolean").alias("KBG_afgerond__c"),
    F.col("Type_Project__c").cast("string").alias("Type_Project__c"),
    F.col("Aanmaak_klantnr_s_ok__c").cast("string").alias("Aanmaak_klantnr_s_ok__c"),
    F.col("Deadline_KBG__c").cast("timestamp").alias("Deadline_KBG__c"),
    F.col("KBG_Opgestart__c").cast("string").alias("KBG_Opgestart__c"),
    F.col("Kopers_te_contacteren_vanaf__c").cast("string").alias("Kopers_te_contacteren_vanaf__c"),
    F.col("Leidraad_OK__c").cast("string").alias("Leidraad_OK__c"),
    F.col("Nr_sjabloon_offerte__c").cast("string").alias("Nr_sjabloon_offerte__c"),
    F.col("Projectleider_WXX_voorgesteld__c").cast("string").alias("Projectleider_WXX_voorgesteld__c"),
    F.col("Start_KBG__c").cast("timestamp").alias("Start_KBG__c"),
    F.col("url").cast("string").alias("url"),
    F.col("Datum_Afspraak__c").cast("timestamp").alias("Datum_Afspraak__c"),
    F.col("KBG_on_hold__c").cast("string").alias("KBG_on_hold__c"),
    F.col("q_Navision_Created_Date__c").cast("timestamp").alias("Navision_Created_Date__c"),
    F.col("q_Navision_Quote_ID__c").cast("string").alias("Navision_Quote_ID__c"),
    F.col("q_Total_Amount__c").cast("double").alias("Total_Amount__c"),
    F.col("Externe_KBG__c").cast("boolean").alias("Externe_KBG__c"),
    F.col("q_URL_BC").cast("string").alias("url_bc"),
    F.col("Overdracht_KBG__c").cast("timestamp").alias("Overdracht_KBG__c"),
    F.col("q_Status").cast("string").alias("offerte_status"),
)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controles
res = spark.read.table(TARGET_TABLE)
print("bron (RecordType KBG):      ", opp.filter(F.col("RecordTypeId") == RT_KBG).count())
print("silver:                     ", res.count())
print("dubbele Id:                 ", res.groupBy("Id").count().filter("count > 1").count())
print("met date_closed:            ", res.filter(F.col("date_closed").isNotNull()).count())
print("met quote:                  ", res.filter(F.col("Navision_Quote_ID__c").isNotNull()).count())
print("met parent-gegevens:        ", res.filter(F.col("Leidraad_OK__c").isNotNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
