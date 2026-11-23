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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Contacten'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel:
#   tabel Contacten (BC cmfrtWDSContacts) + helper-queries Account en 'Account (2)' (Salesforce Account)
# Bron  : cmfrtWDSContacts (kolommen zoals BC API: no, name, address, city, postCode, companyName,
#         cmfrtWDSSFAccountID, cmfrtWDSSFID), Account
# Doel  : Silver-tabel dim_contact
#
# Mapping modelnaam -> deltakolom (enkel kolommen met speciale tekens wijzigen):
#   Name.1   -> name_1     (naam van het contact in BC)
#   Name.1.1 -> name_1_1   (naam van het hoofdaccount in Salesforce)
#   overige kolommen behouden hun naam (ContactKey, No, address, city, postCode, Company_Name,
#   Name, cmfrtWDSSFAccountID, cmfrtWDSSFID)
#
# DAX berekende kolommen in tabel Contacten: geen.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"  # M-parameter Bedrijf
TARGET_TABLE = "lh_silver.silver.dim_contact"

bc = spark.read.table("lh_bronze.bronze.cmfrtWDSContacts")
Account = spark.read.table("lh_bronze.bronze.Account")

# M ('Account (2)'): Table.SelectColumns(Account, {Id, Name, ParentId, ...})
account2 = Account.select("Id", "Name", "ParentId", "Woodstoxx_Contact_Number__c", "Woodstoxx_Customer_Number__c")

# M (Account): Table.SelectRows(ParentId <> null and Woodstoxx_Contact_Number__c <> null)
#   + NestedJoin op ParentId = Account (2).Id (left outer) + expand Name -> Name.1 (naam hoofdaccount)
parent = account2.select(F.col("Id").alias("p_Id"), F.col("Name").alias("p_Name"))
account = (
    account2
    .filter(F.col("Woodstoxx_Contact_Number__c").isNotNull() & F.col("ParentId").isNotNull())
    .join(parent, F.col("ParentId") == F.col("p_Id"), "left")
    .select(F.col("Id").alias("acc_Id"), F.col("p_Name").alias("acc_parent_name"))
    .dropDuplicates(["acc_Id"])
)

# M: Table.SelectColumns + AddColumn Name (= Bedrijf) + RenameColumns (name -> Name.1, no -> No, companyName -> Company_Name)
contacts = bc.select(
    F.col("no").alias("No"),
    F.col("name").alias("Name_1"),
    F.col("address").alias("address"),
    F.col("city").alias("city"),
    F.col("postCode").alias("postCode"),
    F.col("companyName").alias("Company_Name"),
    F.col("cmfrtWDSSFAccountID").alias("cmfrtWDSSFAccountID"),
    F.col("cmfrtWDSSFID").alias("cmfrtWDSSFID"),
).withColumn("Bedrijf_Name", F.lit(BEDRIJF))

silver = (
    contacts
    # M: Table.AddColumn ContactKey = Text.Combine({[Name], [No]}, "-") (concat_ws slaat net als Text.Combine null over)
    .withColumn("ContactKey", F.concat_ws("-", F.col("Bedrijf_Name"), F.col("No")))
    # M: NestedJoin op cmfrtWDSSFAccountID = Account.Id (left outer) + expand Name.1 -> Name.1.1
    .join(account, F.col("cmfrtWDSSFAccountID") == F.col("acc_Id"), "left")
    .select(
        F.col("ContactKey").cast("string").alias("ContactKey"),
        F.col("No").cast("string").alias("No"),
        F.col("Name_1").cast("string").alias("name_1"),
        F.col("address").cast("string").alias("address"),
        F.col("city").cast("string").alias("city"),
        F.col("postCode").cast("string").alias("postCode"),
        F.col("Company_Name").cast("string").alias("Company_Name"),
        F.col("Bedrijf_Name").cast("string").alias("Name"),
        F.col("cmfrtWDSSFAccountID").cast("string").alias("cmfrtWDSSFAccountID"),
        F.col("cmfrtWDSSFID").cast("string").alias("cmfrtWDSSFID"),
        F.col("acc_parent_name").cast("string").alias("name_1_1"),
    )
)

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controles
print("cmfrtWDSContacts:                  ", bc.count())
print("dim_contact:                  ", spark.read.table(TARGET_TABLE).count())
print("dim_contact met hoofdaccount: ", spark.read.table(TARGET_TABLE).filter(F.col("name_1_1").isNotNull()).count())
print("dubbele ContactKey:           ", spark.read.table(TARGET_TABLE).groupBy("ContactKey").count().filter("count > 1").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
