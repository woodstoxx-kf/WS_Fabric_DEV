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

# Fabric notebook (PySpark): Bronze -> Silver voor de helper-queries 'Job - Subprojecten' en 'Job - Hoofdprojecten'.
# Bron  : cmfrtAPIJobExtended (cmfrtAPIJobExtended)  -> dim_subproject_map
#         cmfrtWDSJobExtended (cmfrtWDSJobExtended)  -> dim_hoofdproject
# Doel  : silver dim_subproject_map, dim_hoofdproject (andere notebooks lezen deze tabellen)
# Runvolgorde: 1e (vóór de notebooks die dim_subproject_map of dim_hoofdproject lezen: fct_projectpost, fct_budgetpost, fct_middellijst, fct_vorderingsstaat en later dim_project)
#
# Mapping modelnaam -> deltakolom staat bij de RENAME-dictionaries hieronder (commentaar '# modelnaam').
# Er zijn geen DAX-kolommen voor deze twee helper-queries.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"  # M: parameter Bedrijf

SRC_API = "lh_bronze.bronze.cmfrtAPIJobExtended"
SRC_WDS = "lh_bronze.bronze.cmfrtWDSJobExtended"
TGT_SUB = "lh_silver.silver.dim_subproject_map"
TGT_HOOFD = "lh_silver.silver.dim_hoofdproject"

# ---------------------------------------------------------------------------
# Job - Subprojecten (M: cmfrtAPIJobExtended)
# ---------------------------------------------------------------------------
RENAME_SUB = {
    "no": "project",                       # Project
    "cmfrtJOMainJobNo": "hoofdproject",    # Hoofdproject
    "cmfrtJOSubjob": "deelproject",        # Deelproject
    "cmfrtJOProjectType": "projecttype",   # Projecttype
    "billToName": "klant",                 # Klant
    "creationDate": "creatiedatum",        # Creatiedatum
    "personResponsible": "ipl",            # IPL
    "cmfrtBAProjectLeader": "epl",         # EPL
    "description": "projectomschrijving",  # Projectomschrijving
    "startingDate": "begindatum",          # Begindatum
    "cmfrtBACustomField12": "extra_status",  # Extra Status
}

src_api = spark.read.table(SRC_API)

sub = (
    # M: Table.SelectColumns(...)
    src_api.select(*RENAME_SUB.keys())
    # M: Table.RenameColumns(...)
    .select([F.col(b).alias(n) for b, n in RENAME_SUB.items()])
    .withColumn("creatiedatum", F.col("creatiedatum").cast("date"))
    .withColumn("begindatum", F.col("begindatum").cast("date"))
    .withColumn("deelproject", F.col("deelproject").cast("boolean"))
    # M: Table.AddColumn(..., "Bedrijf", each Bedrijf)
    .withColumn("bedrijf", F.lit(BEDRIJF))
    # M: Text.Combine({[Bedrijf], [no]}, "-")  (concat_ws slaat net als Text.Combine nulls over)
    .withColumn("key", F.concat_ws("-", "bedrijf", "project"))
    # M: Text.Combine({[Bedrijf], [Hoofdproject]}, "-")
    .withColumn("main_key", F.concat_ws("-", "bedrijf", "hoofdproject"))
)

(sub.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(TGT_SUB))

# ---------------------------------------------------------------------------
# Job - Hoofdprojecten (M: cmfrtWDSJobExtended)
# ---------------------------------------------------------------------------
RENAME_HOOFD = {
    "no": "no",                                         # no
    "description": "omschrijving_hoofdproject",         # Omschrijving Hoofdproject
    "creationDate": "creatiedatum_hoofdproject",        # Creatiedatum Hoofdproject
    "startingDate": "begindatum_hoofdproject",          # Begindatum Hoofdproject
    "endingDate": "einddatum_hoofdproject",             # Einddatum Hoofdproject
    "status": "status_hoofdproject",                    # Status Hoofdproject
    "sellToCustomerName": "klant_hoofdproject",         # Klant Hoofdproject
    "sellToContactNo": "contact_hoofdproject",          # Contact Hoofdproject
    "cmfrtJOSubjob": "cmfrt_jo_subjob",                 # cmfrtJOSubjob (blijft ongewijzigd in M; altijd false door de filter)
    "cmfrtJOProjectType": "project_type_hoofdproject",  # Project type hoofdproject
    "cmfrtBACustomField4": "commentaar_vp",             # Commentaar VP
    "cmfrtBACustomField6": "herstelling_hoofdproject",  # Herstelling Hoofdproject
    "cmfrtBACustomField12": "extra_status_hoofdproject",  # Extra Status Hoofdproject
    "cmfrtBACustomField13": "nacalculatie_ok",          # Nacalculatie OK
    "cmfrtWDSClosingDate": "datum_ca_hoofdproject",     # Datum CA Hoofdproject
    "cmfrtWDSMargin": "aangepaste_marge_hoofdproject",  # Aangepaste Marge Hoofdproject
}

src_wds = spark.read.table(SRC_WDS)

hoofd = (
    # M: Table.SelectColumns(...)
    src_wds.select(*RENAME_HOOFD.keys())
    # M: Table.SelectRows(..., each [cmfrtJOSubjob] = false)
    .filter(F.col("cmfrtJOSubjob").cast("boolean") == F.lit(False))
    # M: Table.RenameColumns(...)
    .select([F.col(b).alias(n) for b, n in RENAME_HOOFD.items()])
    .withColumn("creatiedatum_hoofdproject", F.col("creatiedatum_hoofdproject").cast("date"))
    .withColumn("begindatum_hoofdproject", F.col("begindatum_hoofdproject").cast("date"))
    .withColumn("einddatum_hoofdproject", F.col("einddatum_hoofdproject").cast("date"))
    .withColumn("datum_ca_hoofdproject", F.col("datum_ca_hoofdproject").cast("date"))
    .withColumn("cmfrt_jo_subjob", F.col("cmfrt_jo_subjob").cast("boolean"))
    # M: Percentage.Type + Table.TransformColumns(..., each _ / 100)
    .withColumn("aangepaste_marge_hoofdproject", F.col("aangepaste_marge_hoofdproject").cast("double") / 100)
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("key", F.concat_ws("-", "bedrijf", "no"))
)

(hoofd.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(TGT_HOOFD))

# Controle tegenover de bron
sub_t = spark.read.table(TGT_SUB)
hoofd_t = spark.read.table(TGT_HOOFD)
print("bron api (alle rijen):          ", src_api.count())
print("dim_subproject_map:             ", sub_t.count())
print("  dubbele key (verwacht 0):     ", sub_t.count() - sub_t.select("key").distinct().count())
print("  zonder hoofdproject:          ", sub_t.filter(F.col("hoofdproject").isNull()).count())
print("bron wds (alle rijen):          ", src_wds.count())
print("dim_hoofdproject (Subjob=false):", hoofd_t.count())
print("  dubbele key (verwacht 0):     ", hoofd_t.count() - hoofd_t.select("key").distinct().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
