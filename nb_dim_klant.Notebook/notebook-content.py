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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Klanten'.
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Klanten):
#   cmfrtAPICustomers -> SelectColumns -> Custom_Field_8 = "" -> hernoemen -> Creatiedatum als date -> Bedrijf
#   -> Key = Bedrijf & Nr (zonder scheidingsteken) -> ContactKey = Bedrijf-Contact
#   -> join Contacten (LeftOuter) op ContactKey -> Hoofdklant -> Klantnaam = Hoofdklant, anders Naam
# Bronnen: cmfrtAPICustomers (bronze) en dim_contact (silver, nb_contacten)
# Doel   : dim_klant
#
# Mapping modelnaam -> deltakolom
#   Custom_Field_8 -> custom_field_8 | Hoofdklant -> hoofdklant | Klantnaam -> klantnaam | Bedrijf -> bedrijf
#   Nr -> nr | Naam -> naam | Adres -> adres | Stad -> stad | Telefoon -> telefoon | Kredietlimiet -> kredietlimiet
#   Betalingsconditie -> betalingsconditie | Verkoper -> verkoper | Land -> land | Geblokkeerd -> geblokkeerd
#   BTW Nummer -> btw_nummer | Postcode -> postcode | Email -> email | BTW Productgroep -> btw_productgroep
#   Contact -> contact | GSM Nummer -> gsm_nummer | Creatiedatum -> creatiedatum | Creatie door -> creatie_door
#   Key -> key | ContactKey -> contact_key | Klant met bankwaarborg -> klant_met_bankwaarborg
#
# DAX-kolommen: geen in Klanten.
# TODO: Key heeft hier geen "-" (bug B10, zonder effect in het model); bewust behouden zoals in M. Eén keyconventie later beslissen.
# Runvolgorde: na nb_contacten (dim_contact).

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.dim_klant"

# Kolommen in dim_contact zoals nb_contacten ze wegschrijft (model: ContactKey en 'Name.1.1' = naam hoofdaccount)
CONTACT_KEY_COL = "ContactKey"
CONTACT_HOOFDACCOUNT_COL = "name_1_1"

cust = spark.read.table("lh_bronze.bronze.cmfrtAPICustomers")
contact = spark.read.table("lh_silver.silver.dim_contact").select(
    F.col(CONTACT_KEY_COL).alias("ct_contact_key"),
    F.col(CONTACT_HOOFDACCOUNT_COL).cast("string").alias("hoofdklant"),
)

basis = (cust.select(
        F.col("no").cast("string").alias("nr"),
        F.col("name").cast("string").alias("naam"),
        F.col("address").cast("string").alias("adres"),
        F.col("city").cast("string").alias("stad"),
        F.col("phoneNo").cast("string").alias("telefoon"),
        F.col("creditLimitLCY").cast("double").alias("kredietlimiet"),
        F.col("paymentTermsCode").cast("string").alias("betalingsconditie"),
        F.col("salespersonCode").cast("string").alias("verkoper"),
        F.col("countryRegionCode").cast("string").alias("land"),
        F.col("blocked").cast("string").alias("geblokkeerd"),
        F.col("vatRegistrationNo").cast("string").alias("btw_nummer"),
        F.col("postCode").cast("string").alias("postcode"),
        F.col("eMail").cast("string").alias("email"),
        F.col("vatBusPostingGroup").cast("string").alias("btw_productgroep"),
        F.col("primaryContactNo").cast("string").alias("contact"),
        F.col("mobilePhoneNo").cast("string").alias("gsm_nummer"),
        F.col("cmfrtBACustomField5").cast("string").alias("klant_met_bankwaarborg"),
        F.col("systemCreatedAt").cast("date").alias("creatiedatum"),   # M: type date
        F.col("systemCreatedBy").cast("string").alias("creatie_door"),
    )
    .withColumn("custom_field_8", F.lit(""))                           # M: Custom_Field_8 = ""
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("key", F.concat_ws("", F.col("bedrijf"), F.col("nr")))
    .withColumn("contact_key", F.concat_ws("-", F.col("bedrijf"), F.col("contact"))))

silver = (basis
    # M: NestedJoin Contacten (LeftOuter) op ContactKey, uitvouwen 'Name.1.1' als Hoofdklant
    .join(contact, F.col("contact_key") == F.col("ct_contact_key"), "left").drop("ct_contact_key")
    # M: Klantnaam = if Hoofdklant <> null then Hoofdklant else Naam
    .withColumn("klantnaam", F.when(F.col("hoofdklant").isNotNull(), F.col("hoofdklant")).otherwise(F.col("naam")))
    .select(
        "custom_field_8", "hoofdklant", "klantnaam", "bedrijf", "nr", "naam", "adres", "stad", "telefoon",
        "kredietlimiet", "betalingsconditie", "verkoper", "land", "geblokkeerd", "btw_nummer", "postcode", "email",
        "btw_productgroep", "contact", "gsm_nummer", "creatiedatum", "creatie_door", "key", "contact_key",
        "klant_met_bankwaarborg",
    ))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Controle: de left join mag het aantal rijen niet wijzigen
print("bron cmfrtAPICustomers:        ", cust.count())
print("silver:                   ", spark.read.table(TARGET_TABLE).count())
print("met hoofdklant:           ", spark.read.table(TARGET_TABLE).filter(F.col("hoofdklant").isNotNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
