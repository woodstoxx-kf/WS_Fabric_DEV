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

# Fabric notebook (PySpark): bron -> Bronze voor de Visual Planning CSV-export ('Visual Planning').
# Vervangt de dataflow df_visual_planning (27/11/2026; de dataflow is dezelfde dag verwijderd na geslaagde runs).
# Waarom een notebook i.p.v. de dataflow: de dataflow had een aparte verbinding (Web, anoniem) met eigen aanmelding.
#   Die raakte los ("Credentials are required to connect to the Web source") en liet de hele hoofdpipeline falen.
#   Het notebook haalt de export rechtstreeks op; er is geen verbinding meer die kan vervallen. Zelfde werkwijze als
#   nb_bronze_planning_werk.
# Doel : lh_bronze.bronze.vp_visual_planning  (zelfde naam en vorm als voorheen uit de dataflow, zodat
#        nb_visual_planning (silver) en nb_tests ongewijzigd blijven)
#
# Nagebootst gedrag van de dataflow (Csv.Document(..., [Delimiter=";", Columns=12, Encoding=1252,
#   QuoteStyle=QuoteStyle.None]) + Table.PromoteHeaders + alles als tekst):
#   - codering Windows-1252, scheidingsteken ';'
#   - QuoteStyle.None: aanhalingstekens hebben GEEN betekenis; ze blijven gewoon in de tekst staan en een ';' tussen
#     aanhalingstekens splitst toch. Elke regeleinde (CRLF, LF of CR) begint een nieuwe rij.
#   - Columns=12: precies 12 kolommen; extra velden op een regel vallen weg, ontbrekende velden worden null.
#   - eerste regel = kolomnamen (zoals in de export, bv. 'PL(Naam)'; Delta column mapping laat dat toe).
#     Lege kolomnaam -> 'ColumnN' (zoals Power Query); dubbele naam -> '_1', '_2' achteraan.
#   - alle waarden als tekst; lege velden blijven een lege tekst ''.
# Afwijkingen (aannames):
#   - volledig lege regels worden overgeslagen. In de dataflow gaven die een rij met enkel lege/null-waarden; silver
#     filtert ze toch weg (Taaknaam moet TRAP of TREDE bevatten), dus het eindresultaat is hetzelfde.
#   - voor het overschrijven vergelijkt het notebook kolommen en aantal rijen met de vorige versie van de tabel en
#     meldt verschillen (ter controle bij de overgang; het notebook faalt er niet op).
# De export-URL bevat de toegangscode van Visual Planning (keuze B: bewust in de code, geen Key Vault). Het is een
#   andere export (andere code) dan die van Planning Werk.

import re
import ssl
import tempfile
from urllib.parse import urlparse

import requests
from pyspark.sql import types as T

EXPORT_URL = "https://fr02.visual-planning.com/woodstock/eventexport.do?PLANNING=WOODSTOXX_V0&EXPORT=69EC-1399-5A87-C760-1599-B898-5612-622A"
TARGET_TABLE = "lh_bronze.bronze.vp_visual_planning"
AANTAL_KOLOMMEN = 12
CODERING = "cp1252"


def ca_bundel_met_ontbrekende_tussencertificaten(host, max_stappen=4):
    """Kopie uit nb_bronze_planning_werk. De server van Visual Planning stuurt enkel zijn eigen certificaat mee,
    zonder tussencertificaat(en). Browsers en Windows halen die zelf op; Python niet. Hier: de ontbrekende
    certificaten ophalen via 'Authority Information Access' (AIA) in het certificaat zelf en ze toevoegen aan de
    standaard-CA-bundel. Veilig: de keten moet nog altijd eindigen bij een vertrouwd basiscertificaat uit certifi;
    een vervalst tussencertificaat wordt dus geweigerd. Basiscertificaten (self-signed) worden nooit toegevoegd."""
    import certifi
    from cryptography import x509
    from cryptography.hazmat.primitives.serialization import Encoding
    from cryptography.x509.oid import AuthorityInformationAccessOID, ExtensionOID

    cert = x509.load_pem_x509_certificate(ssl.get_server_certificate((host, 443)).encode())
    extra = []
    for _ in range(max_stappen):
        if cert.issuer == cert.subject:
            break
        try:
            aia = cert.extensions.get_extension_for_oid(ExtensionOID.AUTHORITY_INFORMATION_ACCESS).value
        except x509.ExtensionNotFound:
            break
        urls = [d.access_location.value for d in aia if d.access_method == AuthorityInformationAccessOID.CA_ISSUERS]
        if not urls:
            break
        data = requests.get(urls[0], timeout=60).content
        cert = (x509.load_pem_x509_certificate(data) if data.lstrip().startswith(b"-----BEGIN")
                else x509.load_der_x509_certificate(data))
        if cert.issuer == cert.subject:
            # basiscertificaat: NOOIT toevoegen (via HTTP opgehaald); het moet al in certifi staan
            break
        print(f"  tussencertificaat toegevoegd: {cert.subject.rfc4514_string()} (uitgegeven door {cert.issuer.rfc4514_string()})")
        extra.append(cert.public_bytes(Encoding.PEM))
    bundel = tempfile.NamedTemporaryFile(delete=False, suffix=".pem")
    bundel.write(open(certifi.where(), "rb").read() + b"\n" + b"\n".join(extra))
    bundel.close()
    return bundel.name


try:
    antwoord = requests.get(EXPORT_URL, timeout=300)
except requests.exceptions.SSLError:
    print("Certificaatketen van de server is onvolledig; ontbrekende tussencertificaten worden aangevuld.")
    antwoord = requests.get(EXPORT_URL, timeout=300,
                            verify=ca_bundel_met_ontbrekende_tussencertificaten(urlparse(EXPORT_URL).hostname))
antwoord.raise_for_status()
inhoud = antwoord.content
if inhoud.startswith(b"PK") or inhoud.lstrip()[:1] == b"<":
    raise ValueError(
        f"Export is geen CSV (content-type '{antwoord.headers.get('Content-Type')}', begint met {inhoud[:20]!r}). "
        "Controleer de export in Visual Planning.")

tekst = inhoud.decode(CODERING, errors="replace")
regels = [r for r in re.split(r"\r\n|\r|\n", tekst) if r != ""]
if not regels:
    raise ValueError("Export van Visual Planning is leeg.")


def twaalf_velden(regel):
    velden = regel.split(";")[:AANTAL_KOLOMMEN]
    return velden + [None] * (AANTAL_KOLOMMEN - len(velden))


kop = twaalf_velden(regels[0])
kolommen, gezien = [], {}
for i, naam in enumerate(kop):
    naam = naam if naam not in (None, "") else f"Column{i + 1}"
    if naam in gezien:
        gezien[naam] += 1
        naam = f"{naam}_{gezien[naam]}"
    else:
        gezien[naam] = 0
    kolommen.append(naam)

rijen = [tuple(twaalf_velden(r)) for r in regels[1:]]
schema = T.StructType([T.StructField(c, T.StringType(), True) for c in kolommen])
bronze = spark.createDataFrame(rijen, schema)

# Controle t.o.v. de vorige versie (uit de dataflow of de vorige run)
if spark.catalog.tableExists(TARGET_TABLE):
    vorige = spark.read.table(TARGET_TABLE)
    if vorige.columns != kolommen:
        print("LET OP: kolommen verschillen van de vorige versie")
        print("  vorige:", vorige.columns)
        print("  nieuw: ", kolommen)
    print("rijen vorige versie:", vorige.count())

(bronze.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    # kolomnamen met spaties of haakjes ('Start date', 'PL(Naam)') vereisen Delta column mapping
    .option("delta.columnMapping.mode", "name")
    .saveAsTable(TARGET_TABLE))

print("kolommen:", kolommen)
print("rijen in export:", len(rijen))
print("vp_visual_planning:", spark.read.table(TARGET_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
