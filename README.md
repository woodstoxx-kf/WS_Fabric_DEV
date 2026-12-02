# WS_Fabric_DEV

Fabric-werkruimte voor de migratie van het rapport Projectstatus (Woodstoxx) naar een medallion-architectuur.
De mappen in deze repository zijn de mappen in de werkruimte (Fabric neemt ze over bij "Update all").

| Map | Inhoud |
|---|---|
| `01 Bronze` | Ophalen van de bronnen: dataflows (Business Central, Salesforce, SharePoint, Excel), notebooks voor Visual Planning, pl_load_data_bronze, lh_bronze |
| `02 Silver` | nb_run_silver (alle silver-notebooks in één Spark-sessie), pl_bronze_to_silver, lh_silver |
| `02 Silver/Dimensies` | Projecten, klanten, artikelen, resources, gebruikers, ... |
| `02 Silver/Feiten` | Posten, vorderingsstaten, aankoop, Care, planning, ... |
| `02 Silver/Referentie` | nb_statische_lijsten (rechten per gebruiker en vaste lijsten), nb_feestdagen |
| `03 Gold` | Rapportklare tabellen, nb_run_gold (incl. vernieuwen van het model), pl_silver_to_gold, lh_gold |
| `04 Model en rapporten` | Semantisch model sm_Projectstatus, rapport Projectstatus, rapport Projectstatus voorstel |
| `05 Orkestratie en meldingen` | pl_MASTER (werkdagen 8:05) en de Teams-melding bij een fout (Activator) |
| `06 Tests en controles` | nb_tests, nb_test_rls (beveiliging per gebruiker), nb_validatie_model |
| `docs` | Documentatie en kopieën van de pagina's voor de klant (`docs/klant`) |

Werkwijze: elke wijziging op een aparte branch, na controle samengevoegd in `main` (merge --no-ff).
Pipelines verwijzen naar notebooks en dataflows via hun ID; nb_run_silver en nb_run_gold starten notebooks op naam.
