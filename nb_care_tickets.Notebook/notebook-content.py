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

# Fabric notebook (PySpark): Bronze -> Silver voor 'Woodstoxx Care' (+ helper-query 'Woodstoxx Onderhoud').
# Bron   : lh_bronze.bronze.`Woodstoxx Care` (SharePoint-lijst e20d076b...; 'Toegewezen aan' al uitgeklapt naar title + email)
#          lh_bronze.bronze.`Woodstoxx Onderhoud` (SharePoint-lijst 0eb51955..., ruwe kopie)
# Doel   : care_tickets
#
# DAX-kolommen Documenten en Link: hier berekend (beslissing E2, zie onderaan).
# Kleur (gemaakt + status + TODAY()): in gold (nb_gold_feiten).
#
# Mapping modelnaam -> deltakolom
#   C-nummer -> c_nummer                              Status -> status
#   Probleem -> probleem                              Document Link -> document_link
#   stad/gemeente -> stad_gemeente                    Garantie WXX -> garantie_wxx
#   Contact via -> contact_via                        Type werk -> type_werk
#   Type houtsoort -> type_houtsoort                  Project- of factuurnummer -> project_of_factuurnummer
#   Naam klant -> naam_klant                          Email adres -> email_adres
#   Telefoonnummer -> telefoonnummer                  Adres project -> adres_project
#   Type aanvraag -> type_aanvraag                    Beschrijving aanvraag -> beschrijving_aanvraag
#   Prioriteit -> prioriteit                          DBfact? oude klant? -> dbfact_oude_klant
#   Toegewezen aan -> toegewezen_aan                  email -> email
#   Gerapporteerd op -> gerapporteerd_op              Gekoppelde bestanden -> gekoppelde_bestanden
#   Probleem geregistreerd door -> probleem_geregistreerd_door   mail -> mail
#   offerte maken? -> offerte_maken                   Kleurlabel -> kleurlabel
#   Activum-id voor compliance -> activum_id_voor_compliance     Uitgiftebron -> uitgiftebron
#   Afbeeldingen -> afbeeldingen                      Verantwoordelijke -> verantwoordelijke
#   Klant gecontacteerd? -> klant_gecontacteerd       Datum laatste contact -> datum_laatste_contact
#   Interventie ingepland? -> interventie_ingepland   Datum interventie -> datum_interventie
#   Nr. -> nr                                         Nieuw projectnummer -> nieuw_projectnummer
#   Id -> id                                          Inhoudstype -> inhoudstype
#   Gewijzigd -> gewijzigd                            Gemaakt -> gemaakt
#   Gemaakt door -> gemaakt_door                      Gewijzigd door -> gewijzigd_door
#   Versie -> versie                                  Bewerken -> bewerken
#   Type -> type                                      Aantal onderliggende objecten -> aantal_onderliggende_objecten
#   Aantal onderliggende mappen -> aantal_onderliggende_mappen   Labelinstelling -> labelinstelling
#   Retentielabel -> retentielabel                    Retentielabel toegepast -> retentielabel_toegepast
#   Label is toegepast door -> label_is_toegepast_door           Item is een record -> item_is_een_record
#   App gemaakt door -> app_gemaakt_door              App gewijzigd door -> app_gewijzigd_door
#   Plaatsingsdatum -> plaatsingsdatum                Taal -> taal
#   Stuur Mail -> stuur_mail                          Adres -> adres
#   Stad/Gemeente 2 (bronkolom 'Stad/Gemeente' in Onderhoud, hernoemd) -> stad_gemeente_2   Tel. nr -> tel_nr
#   Beplanting zwembad/vijver -> beplanting_zwembad_vijver
#   Houtsoort + oppervlakte -> houtsoort_oppervlakte  Bijlagen -> bijlagen

from pyspark.sql import functions as F
from pyspark.sql import types as T

SRC_CARE = "lh_bronze.bronze.`Woodstoxx Care`"
SRC_ONDERHOUD = "lh_bronze.bronze.`Woodstoxx Onderhoud`"
TARGET_TABLE = "lh_silver.silver.care_tickets"

# (modelnaam/bronkolom, deltakolom, type)
COLUMNS = [
    ("C-nummer", "c_nummer", "string"),
    ("Status", "status", "string"),
    ("Probleem", "probleem", "string"),
    ("Document Link", "document_link", "string"),
    ("stad/gemeente", "stad_gemeente", "string"),
    ("Garantie WXX", "garantie_wxx", "boolean"),
    ("Contact via", "contact_via", "string"),
    ("Type werk", "type_werk", "string"),
    ("Type houtsoort", "type_houtsoort", "string"),
    ("Project- of factuurnummer", "project_of_factuurnummer", "string"),
    ("Naam klant", "naam_klant", "string"),
    ("Email adres", "email_adres", "string"),
    ("Telefoonnummer", "telefoonnummer", "string"),
    ("Adres project", "adres_project", "string"),
    ("Type aanvraag", "type_aanvraag", "string"),
    ("Beschrijving aanvraag", "beschrijving_aanvraag", "string"),
    ("Prioriteit", "prioriteit", "string"),
    ("DBfact? oude klant?", "dbfact_oude_klant", "boolean"),
    ("Toegewezen aan", "toegewezen_aan", "string"),
    ("email", "email", "string"),
    ("Gerapporteerd op", "gerapporteerd_op", "timestamp"),
    ("Gekoppelde bestanden", "gekoppelde_bestanden", "string"),
    ("Probleem geregistreerd door", "probleem_geregistreerd_door", "string"),
    ("mail", "mail", "string"),
    ("offerte maken?", "offerte_maken", "string"),
    ("Kleurlabel", "kleurlabel", "string"),
    ("Activum-id voor compliance", "activum_id_voor_compliance", "string"),
    ("Uitgiftebron", "uitgiftebron", "string"),
    ("Afbeeldingen", "afbeeldingen", "string"),
    ("Verantwoordelijke", "verantwoordelijke", "string"),
    ("Klant gecontacteerd?", "klant_gecontacteerd", "boolean"),
    ("Datum laatste contact", "datum_laatste_contact", "timestamp"),
    ("Interventie ingepland?", "interventie_ingepland", "boolean"),
    ("Datum interventie", "datum_interventie", "timestamp"),
    ("Nr.", "nr", "string"),
    ("Nieuw projectnummer", "nieuw_projectnummer", "string"),
    ("Id", "id", "long"),
    ("Inhoudstype", "inhoudstype", "string"),
    ("Gewijzigd", "gewijzigd", "timestamp"),
    ("Gemaakt", "gemaakt", "timestamp"),
    ("Gemaakt door", "gemaakt_door", "string"),
    ("Gewijzigd door", "gewijzigd_door", "string"),
    ("Versie", "versie", "string"),
    ("Bewerken", "bewerken", "string"),
    ("Type", "type", "string"),
    ("Aantal onderliggende objecten", "aantal_onderliggende_objecten", "string"),
    ("Aantal onderliggende mappen", "aantal_onderliggende_mappen", "string"),
    ("Labelinstelling", "labelinstelling", "string"),
    ("Retentielabel", "retentielabel", "string"),
    ("Retentielabel toegepast", "retentielabel_toegepast", "string"),
    ("Label is toegepast door", "label_is_toegepast_door", "string"),
    ("Item is een record", "item_is_een_record", "string"),
    ("App gemaakt door", "app_gemaakt_door", "string"),
    ("App gewijzigd door", "app_gewijzigd_door", "string"),
    ("Plaatsingsdatum", "plaatsingsdatum", "timestamp"),
    ("Taal", "taal", "string"),
    ("Stuur Mail", "stuur_mail", "boolean"),
    ("Adres", "adres", "string"),
    ("Stad/Gemeente 2", "stad_gemeente_2", "string"),
    ("Tel. nr", "tel_nr", "string"),
    ("Beplanting zwembad/vijver", "beplanting_zwembad_vijver", "boolean"),
    ("Houtsoort + oppervlakte", "houtsoort_oppervlakte", "string"),
    ("Bijlagen", "bijlagen", "string"),
]

care = spark.read.table(SRC_CARE)
onderhoud = spark.read.table(SRC_ONDERHOUD)

# Care heeft 'stad/gemeente', Onderhoud 'Stad/Gemeente': in M twee aparte kolommen, Spark vergelijkt kolomnamen
# echter zonder hoofdlettergevoeligheid (en spark.sql.caseSensitive aanzetten zou de gedeelde Spark-sessie van
# nb_run_silver beïnvloeden). Daarom krijgt de Onderhoud-kolom vóór de union een eigen naam.
onderhoud = onderhoud.toDF(*[("Stad/Gemeente 2" if c == "Stad/Gemeente" else c) for c in onderhoud.columns])

# M: Table.ExpandListColumn(..., "Toegewezen aan") + Table.ExpandRecordColumn(..., {"title","email"})
# + Table.RenameColumns(title -> "Toegewezen aan")
# Gebeurt al in de bronze-load (dataflow df_sharepnt_woodstock_care): 'Toegewezen aan' (= title) en 'email'
# komen als tekstkolommen binnen, één rij per toegewezen persoon. Hier niets meer uit te klappen.

# M (helper Woodstoxx Onderhoud): Table.RenameColumns O-Nummer -> C-nummer
# + Table.AddColumn "Type aanvraag" = "Onderhoud" + Table.RenameColumns Titel -> Probleem
onderhoud = (
    onderhoud
    .withColumnRenamed("O-Nummer", "C-nummer")
    .withColumn("Type aanvraag", F.lit("Onderhoud"))
    .withColumnRenamed("Titel", "Probleem")
)
# Vangnet: geneste kolommen (list/record) zet de bronze-load al om of laat ze vallen; mocht er toch één binnenkomen,
# dan wordt die hier als JSON-tekst bewaard zodat de union niet faalt.
for field in onderhoud.schema.fields:
    if not isinstance(field.dataType, (T.StringType, T.NumericType, T.BooleanType, T.TimestampType, T.DateType)):
        onderhoud = onderhoud.withColumn(field.name, F.to_json(F.col(f"`{field.name}`")))

# M: Table.Combine({Care, Onderhoud}) = union op kolomnaam, ontbrekende kolommen null
combined = care.unionByName(onderhoud, allowMissingColumns=True)

# Enkel de kolommen van het model (extra Onderhoud-kolommen vallen weg, TODO: controleren of die in het model nodig zijn)
silver = combined.select(*[
    (F.col(f"`{src}`").cast(dtype) if src in combined.columns else F.lit(None).cast(dtype)).alias(dst)
    for src, dst, dtype in COLUMNS
])

# DAX Documenten = IF([Document Link] <> "", "https://woodstoxx.sharepoint.com" & [Document Link], "")
#   (lege link -> lege tekst, zoals het origineel; null telt als leeg)
# DAX Link = IF([C-nummer] <> "", IF(LEFT([C-nummer], 1) = "C", <lijst WXX Afstersales>, <lijst Care Onderhoud>) & Id, "")
#   C-nummers beginnen met C (Care), O-nummers (Onderhoud) met O; LEFT-vergelijking hoofdletterongevoelig zoals DAX.
SITE = "https://woodstoxx.sharepoint.com"
doc = F.coalesce(F.col("document_link"), F.lit(""))
cnr = F.coalesce(F.col("c_nummer"), F.lit(""))
silver = (silver
    .withColumn("documenten", F.when(doc != "", F.concat(F.lit(SITE), doc)).otherwise(F.lit("")))
    .withColumn("link",
        F.when(cnr == "", F.lit(""))
         .when(F.upper(F.substring(cnr, 1, 1)) == "C",
               F.concat(F.lit(SITE + "/Lists/WXX%20Afstersales/DispForm.aspx?ID="), F.col("id").cast("string")))
         .otherwise(F.concat(F.lit(SITE + "/Lists/Care%20Onderhoud/DispForm.aspx?ID="), F.col("id").cast("string")))))

(silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE))

print("care (bron, na uitklappen):", care.count())
print("onderhoud (bron):          ", onderhoud.count())
print("care_tickets:              ", spark.read.table(TARGET_TABLE).count())
spark.read.table(TARGET_TABLE).groupBy("type_aanvraag").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
