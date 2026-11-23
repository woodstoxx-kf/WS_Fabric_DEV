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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Artikelen' (incl. helpers Artikelposten, Itemcategories, Items).
# Reproduceert de Power Query-logica uit Projectstatus.SemanticModel (tabel Artikelen):
#   cmfrtAPIItems -> SelectColumns -> hernoemen -> Bedrijf + Key
#   -> join Artikelposten (som quantity per itemNo = Voorraad) -> join Itemcategories (parentCategory = Artikelcategorie)
#   -> join Users (Full_Name = Gewijzigd Door)
# Bronnen: cmfrtAPIItems, cmfrtAPIItemLedgerEntries, cmfrtAPIItemCategories (bronze) en dim_user (silver, nb_dim_user)
# Doel   : dim_artikel; extra: dim_artikel_categorie = helper 'Items' (no, productgroep, artikelcategorie), nodig voor
#          ProjectPosten/Middellijst (zelfde helper-logica, eenmalig berekend).
#
# Mapping modelnaam -> deltakolom (dim_artikel)
#   Bedrijf -> bedrijf | Key -> key | Voorraad -> voorraad | Nummer -> nummer
#   Omschrijving 1 -> omschrijving_1 | Omschrijving 2 -> omschrijving_2 | Eenheid -> eenheid | type -> type
#   Eenheidsprijs -> eenheidsprijs | Kostprijs -> kostprijs | Leverancier -> leverancier | Geblokkeerd -> geblokkeerd
#   Datum Laatste wijziging -> datum_laatste_wijziging | Logistieke Eenheid -> logistieke_eenheid
#   Productgroep -> productgroep | Type verwerking -> type_verwerking | calculatieprijs -> calculatieprijs
#   systemModifiedBy -> system_modified_by | Artikelcategorie -> artikelcategorie | Gewijzigd Door -> gewijzigd_door
#
# DAX-kolommen: geen in Artikelen.

from pyspark.sql import functions as F

BEDRIJF = "Woodstoxx"
TARGET_TABLE = "lh_silver.silver.dim_artikel"
TARGET_HELPER = "lh_silver.silver.dim_artikel_categorie"

items = spark.read.table("lh_bronze.bronze.cmfrtAPIItems")
ledger = spark.read.table("lh_bronze.bronze.cmfrtAPIItemLedgerEntries")
cats = spark.read.table("lh_bronze.bronze.cmfrtAPIItemCategories")
users = spark.read.table("lh_silver.silver.dim_user")

# M: Artikelposten = Table.Group op itemNo met List.Sum([quantity]) -> Voorraad
voorraad = (ledger.groupBy("itemNo")
    .agg(F.sum(F.col("quantity").cast("double")).alias("voorraad"))
    .withColumnRenamed("itemNo", "vr_item_no"))

# M: Itemcategories (volledige tabel); enkel code + parentCategory nodig
categorie = cats.select(
    F.col("code").alias("cat_code"),
    F.col("parentCategory").cast("string").alias("artikelcategorie"),
)

user_lookup = users.select(
    F.col("user_security_id").alias("usr_id"),
    F.col("full_name").alias("gewijzigd_door"),
)

# M: SelectColumns + RenameColumns + Bedrijf + Key (Text.Combine met "-")
basis = items.select(
    F.col("no").cast("string").alias("nummer"),
    F.col("description").cast("string").alias("omschrijving_1"),
    F.col("description2").cast("string").alias("omschrijving_2"),
    F.col("baseUnitOfMeasure").cast("string").alias("eenheid"),
    F.col("type").cast("string").alias("type"),
    F.col("unitPrice").cast("double").alias("eenheidsprijs"),
    F.col("unitCost").cast("double").alias("kostprijs"),
    F.col("vendorNo").cast("string").alias("leverancier"),
    F.col("blocked").cast("boolean").alias("geblokkeerd"),
    F.col("lastDateModified").cast("timestamp").alias("datum_laatste_wijziging"),
    F.col("salesUnitOfMeasure").cast("string").alias("logistieke_eenheid"),
    F.col("itemCategoryCode").cast("string").alias("productgroep"),
    F.col("cmfrtBAHandleType").cast("string").alias("type_verwerking"),
    F.col("cmfrtBACalculationCost").cast("double").alias("calculatieprijs"),
    F.col("systemModifiedBy").cast("string").alias("system_modified_by"),
).withColumn("bedrijf", F.lit(BEDRIJF)
).withColumn("key", F.concat_ws("-", F.col("bedrijf"), F.col("nummer")))

silver = (basis
    # M: NestedJoin Artikelposten (LeftOuter) op Nummer = itemNo -> Voorraad
    .join(voorraad, basis["nummer"] == voorraad["vr_item_no"], "left").drop("vr_item_no")
    # M: NestedJoin Itemcategories (LeftOuter) op Productgroep = code -> Artikelcategorie
    .join(categorie, F.col("productgroep") == F.col("cat_code"), "left").drop("cat_code")
    # M: NestedJoin Users (LeftOuter) op systemModifiedBy = User_Security_ID -> Gewijzigd Door
    .join(user_lookup, F.col("system_modified_by") == F.col("usr_id"), "left").drop("usr_id")
    .select(
        "bedrijf", "key", "voorraad", "nummer", "omschrijving_1", "omschrijving_2", "eenheid", "type",
        "eenheidsprijs", "kostprijs", "leverancier", "geblokkeerd", "datum_laatste_wijziging",
        "logistieke_eenheid", "productgroep", "type_verwerking", "calculatieprijs",
        "system_modified_by", "artikelcategorie", "gewijzigd_door",
    ))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

# Helper 'Items': no, itemCategoryCode (-> Productgroep), itemCategoryId, parentCategory (-> Artikelcategorie), Bedrijf, ItemKey
helper = (items.select(
        F.col("no").cast("string").alias("no"),
        F.col("itemCategoryCode").cast("string").alias("productgroep"),
        F.col("itemCategoryId").cast("string").alias("item_category_id"),
    )
    .join(categorie, F.col("productgroep") == F.col("cat_code"), "left").drop("cat_code")
    .withColumn("bedrijf", F.lit(BEDRIJF))
    .withColumn("item_key", F.concat_ws("-", F.col("bedrijf"), F.col("no"))))

(helper.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_HELPER))

# Controle: left joins mogen het aantal rijen niet wijzigen (anders dubbele code/itemNo/user in de bron)
print("bron cmfrtAPIItems:            ", items.count())
print(TARGET_TABLE + ":", spark.read.table(TARGET_TABLE).count())
print(TARGET_HELPER + ":", spark.read.table(TARGET_HELPER).count())
print("zonder voorraad:          ", spark.read.table(TARGET_TABLE).filter(F.col("voorraad").isNull()).count())
print("zonder artikelcategorie:  ", spark.read.table(TARGET_TABLE).filter(F.col("artikelcategorie").isNull()).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
