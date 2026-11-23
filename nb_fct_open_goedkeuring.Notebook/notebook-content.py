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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Open goedkeuringsposten'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Open goedkeuringsposten):
#   cmfrtapiwdsApprovalEntrys -> Table.SelectRows(each [status] = "Open")
# Het M-script had omgeving en bedrijf hardgecodeerd ("WOODSTOXX_LIVE", "Woodstoxx"); hier staan ze als parameters.
# Bron  : cmfrtapiwdsApprovalEntrys (bronze)
# Doel  : fct_open_goedkeuring
#
# Mapping modelnaam -> deltakolom (bronkolom camelCase -> snake_case)
#   amount -> amount | amountLCY -> amount_lcy | approvalCode -> approval_code | approvalType -> approval_type
#   approverID -> approver_id | availableCreditLimitLCY -> available_credit_limit_lcy | currencyCode -> currency_code
#   dateTimeSentForApproval -> date_time_sent_for_approval | delegationDateFormula -> delegation_date_formula
#   documentNo -> document_no | documentType -> document_type | dueDate -> due_date | entryNo -> entry_no
#   lastDateTimeModified -> last_date_time_modified | lastModifiedByUserID -> last_modified_by_user_id
#   limitType -> limit_type | recordIDToApprove -> record_id_to_approve | salespersPurchCode -> salespers_purch_code
#   senderID -> sender_id | sequenceNo -> sequence_no | status -> status | systemCreatedAt -> system_created_at
#   systemCreatedBy -> system_created_by | systemId -> system_id | systemModifiedAt -> system_modified_at
#   systemModifiedBy -> system_modified_by | tableID -> table_id | workflowStepInstanceID -> workflow_step_instance_id
#   comment -> comment | numberOfApprovedRequests -> number_of_approved_requests
#   numberOfRejectedRequests -> number_of_rejected_requests | pendingApprovals -> pending_approvals
#   relatedToChange -> related_to_change | ETag -> etag
#   (extra, niet in model) -> omgeving, bedrijf: parameterwaarden, zodat de herkomst vastligt
#
# DAX-kolommen die nog moeten volgen: Vervallen (verwijst naar 'Vervaldatum Factuur' dat niet bestaat; vergelijking met TODAY()).

from pyspark.sql import functions as F

OMGEVING = "WOODSTOXX_LIVE"
BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.fct_open_goedkeuring"

# (bronkolom, deltakolom, type)
COLUMNS = [
    ("amount", "amount", "double"),
    ("amountLCY", "amount_lcy", "double"),
    ("approvalCode", "approval_code", "string"),
    ("approvalType", "approval_type", "string"),
    ("approverID", "approver_id", "string"),
    ("availableCreditLimitLCY", "available_credit_limit_lcy", "double"),
    ("currencyCode", "currency_code", "string"),
    ("dateTimeSentForApproval", "date_time_sent_for_approval", "timestamp"),
    ("delegationDateFormula", "delegation_date_formula", "string"),
    ("documentNo", "document_no", "string"),
    ("documentType", "document_type", "string"),
    ("dueDate", "due_date", "timestamp"),
    ("entryNo", "entry_no", "long"),
    ("lastDateTimeModified", "last_date_time_modified", "timestamp"),
    ("lastModifiedByUserID", "last_modified_by_user_id", "string"),
    ("limitType", "limit_type", "string"),
    ("recordIDToApprove", "record_id_to_approve", "string"),
    ("salespersPurchCode", "salespers_purch_code", "string"),
    ("senderID", "sender_id", "string"),
    ("sequenceNo", "sequence_no", "long"),
    ("status", "status", "string"),
    ("systemCreatedAt", "system_created_at", "timestamp"),
    ("systemCreatedBy", "system_created_by", "string"),
    ("systemId", "system_id", "string"),
    ("systemModifiedAt", "system_modified_at", "timestamp"),
    ("systemModifiedBy", "system_modified_by", "string"),
    ("tableID", "table_id", "long"),
    ("workflowStepInstanceID", "workflow_step_instance_id", "string"),
    ("comment", "comment", "boolean"),
    ("numberOfApprovedRequests", "number_of_approved_requests", "long"),
    ("numberOfRejectedRequests", "number_of_rejected_requests", "long"),
    ("pendingApprovals", "pending_approvals", "long"),
    ("relatedToChange", "related_to_change", "boolean"),
    ("ETag", "etag", "string"),
]

src = spark.read.table("lh_bronze.bronze.cmfrtapiwdsApprovalEntrys")

silver = (src
    # M: Table.SelectRows(..., each [status] = "Open")
    .filter(F.col("status") == "Open")
    .select([F.col(b).cast(t).alias(d) for b, d, t in COLUMNS])
    .withColumn("omgeving", F.lit(OMGEVING))
    .withColumn("bedrijf", F.lit(BEDRIJF)))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("bron (alle rijen):        ", src.count())
print("bron (status = Open):     ", src.filter(F.col("status") == "Open").count())
print("silver:                   ", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
