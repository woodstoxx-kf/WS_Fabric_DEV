# Rapport Projectstatus: wijzigingen voor het nieuwe model (sm_Projectstatus)

Gegenereerd door het omzettingsscript (beslissingen H2 en H3, 26/11/2026). Bladwijzers: zie bladwijzers-wijzigingen.md (aangepast op 27/11/2026).

## Aangepast per pagina

### (filters op rapportniveau)
- rapportfilter verwijderd: ProjectenNAV[Extra_Status_Hoofdproject] (bestond niet; filterde niets)

### Budgetposten
- paginafilter verwijderd: ProjectenNAV[Job_Type_Description] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Klantnaam] (bestond niet; filterde niets)

### Care Projecten
- paginafilter verwijderd: ProjectenNAV[Klantnaam] (bestond niet; filterde niets)
- **pivotTable** (3f337755f903b6b62baf): visualfilter verwijderd: Measures 1[Verwachte kosten] (bestond niet; filterde niets)

### Commercieel Afgesloten
- **pivotTable** (9a617da8aad718e36c01): visualfilter verwijderd: Terugkerende klanten[Houden] (bestond niet; filterde niets)

### Dashboard
- paginafilter verwijderd: Open goedkeuringsposten[Approver_ID] (bestond niet; filterde niets)
- paginafilter verwijderd: Facturen DBFACT[EPL] (bestond niet; filterde niets)
- paginafilter verwijderd: Facturen DBFACT[IPL] (bestond niet; filterde niets)
- paginafilter verwijderd: BetaaldeBonus[PL] (bestond niet; filterde niets)
- **tableEx** «Commercieel afgesloten projecten» (1dc3624693daacaeee09): ProjectenNAV[JobKey] → ProjectenNAV[Key]
- **lineClusteredColumnComboChart** «Projectie plaatsing (effectieve/geprojecteerde dagen)» (1ea223d6140e873905de): Measures 1[Gemiddelde vorig Jaar] → Measures 1[Gemiddelde vorig jaar]; Measures 1[Gemiddelde huidig Jaar] → Measures 1[Gemiddelde huidig jaar]; Measures 1[Projectie + gepresteerd 2026] → Measures 1[Projectie + gepresteerd huidig jaar]; Measures 1[Projectie + gepresteerd 2027] → Measures 1[Projectie + gepresteerd volgend jaar]; Projectie v2[Jaar] → Kalender[Year]; label 'Gemiddelde 20251' → 'Gemiddelde vorig jaar'; label 'Gemiddelde 2025' → 'Gemiddelde vorig jaar'; label 'Gemiddelde 2026' → 'Gemiddelde huidig jaar'; label 'Projectie + gepresteerd 2026' → 'Projectie + gepresteerd huidig jaar'; label 'Projectie + gepresteerd 2027' → 'Projectie + gepresteerd volgend jaar'
- **multiRowCard** «Openstaande inkooporders - CA» (2160f5564e0be37b632a): visualfilter verwijderd: AankoopPosten[Document Nr] (bestond niet; filterde niets)
- **card** «Goed te keuren Facturen» (4e03632b132e19a0b894): Open goedkeuringsposten[Document_No] → Open goedkeuringsposten[documentNo]
- **slicer** (56d4875fe86981e033cc): datumhiërarchie ProjectenNAV[Datum CA Hoofdproject].Maand → ProjectenNAV[maand_ca_hoofdproject]; bewaarde selectie op automatische datumtabel → ProjectenNAV; visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **slicer** «Jaar- Begindatum» (63c16cf3bfc46aeb6ae3): datumhiërarchie ProjectenNAV[Begindatum Hoofdproject].Jaar → ProjectenNAV[jaar_begindatum_hoofdproject]; bewaarde selectie op automatische datumtabel → ProjectenNAV
- **tableEx** «Afgesloten Garanties & Services» (842899a66d4bbabcd0eb): ProjectenNAV[JobKey] → ProjectenNAV[Key]
- **slicer** (8e6a9b6df969f28cc06b): datumhiërarchie ProjectenNAV[Datum CA Hoofdproject].Jaar → ProjectenNAV[jaar_ca_hoofdproject]; bewaarde selectie op automatische datumtabel → ProjectenNAV
- **lineClusteredColumnComboChart** «Omzet per Maand» (b5fcda106a1479470c61): Measures 1[Totaal kosten 2026] → Measures 1[Totaal kosten huidig jaar]; Measures 1[Projectie + omzet 2026] → Measures 1[Projectie + omzet huidig jaar]; Measures 1[Projectie + omzet 2027] → Measures 1[Projectie + omzet volgend jaar]; label 'Totaal kosten 2026' → 'Totaal kosten huidig jaar'; label 'Projectie + omzet 2026' → 'Projectie + omzet huidig jaar'; label 'Projectie + omzet 2027' → 'Projectie + omzet volgend jaar'; Measures 1[Projectie + omzet 2024] → Measures 1[Projectie + omzet 2 jaar terug]; Measures 1[Projectie + omzet 2025] → Measures 1[Projectie + omzet vorig jaar]; Measures 1[Totaal kosten 2025] → Measures 1[Totaal kosten vorig jaar]
- **pivotTable** «Omzet» (f6c8bc5d920592c603c0): visualfilter verwijderd: ProjectenNAV[Extra_Status_Hoofdproject] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)

### Dashboard Floorz
- paginafilter verwijderd: Open goedkeuringsposten[Approver_ID] (bestond niet; filterde niets)
- paginafilter verwijderd: Facturen DBFACT[EPL] (bestond niet; filterde niets)
- paginafilter verwijderd: Facturen DBFACT[IPL] (bestond niet; filterde niets)
- paginafilter verwijderd: BetaaldeBonus[PL] (bestond niet; filterde niets)
- **tableEx** «Commercieel afgesloten projecten» (2f00160c051baecd916a): ProjectenNAV[JobKey] → ProjectenNAV[Key]
- **multiRowCard** «Openstaande inkooporders - CA» (34627715e8d88ae43db9): AankoopPosten[Document Nr] → AankoopPosten[Document NR]; visualfilter verwijderd: AankoopPosten[Document Nr] (bestond niet; filterde niets)
- **multiRowCard** «Openstaande inkooporders - Bedrag» (560f45f0062d70abe096): AankoopPosten[Document Nr] → AankoopPosten[Document NR]; AankoopPosten[Document Nr.] → AankoopPosten[Document NR]
- **pivotTable** «Omzet» (7dc0048c34e680d48b80): visualfilter verwijderd: ProjectenNAV[JobKey] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Extra_Status_Hoofdproject] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **slicer** (866a0dc4188b3dbc79e0): datumkolom ProjectenNAV[Datum CA Hoofdproject] (niveau Maand) → ProjectenNAV[maand_ca_hoofdproject]; visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **clusteredColumnChart** «Projectie plaatsing (effectieve/geprojecteerde dagen)» (93c5d22f99a85e2a0123): Projectie v2[Maand] → Kalender[MonthNameLong]; Projectie v2[Jaar] → Kalender[Year]; Projectie v2[Totaal] → Measures 1[Totaal]
- **card** «Open Vorderingsstaten >8d» (ab9b13318d52e2b4e80a): visualfilter verwijderd: Vorderingsstaten[StatusID] (bestond niet; filterde niets)
- **tableEx** «Afgesloten herstellingen» (b124eb6416444048790a): ProjectenNAV[JobKey] → ProjectenNAV[Key]
- **card** «Open Vorderingsstaten <8d» (b9c0e752de5eee267005): visualfilter verwijderd: Vorderingsstaten[StatusID] (bestond niet; filterde niets)
- **lineClusteredColumnComboChart** «Omzet per Maand» (bb0ceac4d5d13949cc90): Measures 1[Totaal kosten 2025] → Measures 1[Totaal kosten vorig jaar]; Measures 1[Totaal kosten 2024] → Measures 1[Totaal kosten 2 jaar terug]
- **multiRowCard** «Penaliteit» (caf68897b5e213298b9c): visualfilter verwijderd: ProjectenNAV[JobKey] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Extra_Status_Hoofdproject] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets); visualfilter verwijderd: Vorderingsstaten[StatusID] (bestond niet; filterde niets)
- **slicer** (cea273fe6be42880d078): datumkolom ProjectenNAV[Datum CA Hoofdproject] (niveau Jaar) → ProjectenNAV[jaar_ca_hoofdproject]; bewaarde selectie op automatische datumtabel → ProjectenNAV
- **clusteredBarChart** «Workload Producttype - Backorder» (d9598877ade846e83336): visualfilter verwijderd: ProjectenNAV[Extra_Status_Hoofdproject] (bestond niet; filterde niets)

### Extra Opvolging WIP
- paginafilter verwijderd: ProjectenNAV[Extra_Status] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Job_Type_Code] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Extra_Status] (bestond niet; filterde niets)
- **tableEx** (e49939a9b82d575b96e6): visualfilter verwijderd: Measures 1[Verwachte kosten] (bestond niet; filterde niets)
- **tableEx** (f3c3a83e08ea8b3b3dd7): visualfilter verwijderd: Measures 1[Verwachte kosten] (bestond niet; filterde niets)

### Goed te keuren Facturen
- **tableEx** (d34787b6e61087ee25dd): Open goedkeuringsposten[Approver_ID] → Open goedkeuringsposten[approverID]; visualfilter verwijderd: Open goedkeuringsposten[Name] (bestond niet; filterde niets)
- **slicer** (e6ed95b80d89bc857640): Open goedkeuringsposten[Approver_ID] → Open goedkeuringsposten[approverID]

### Locatie projecten
- paginafilter verwijderd: ProjectenNAV[Klantnaam] (bestond niet; filterde niets)

### Nacalculatie
- **tableEx** (0a3688e3f0beb1a538ec): visualfilter verwijderd: Measures 1[Verwachte kosten] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Verkopercode] (bestond niet; filterde niets)

### Openstaande facturen
- **slicer** (e6ed95b80d89bc857640): Open goedkeuringsposten[Approver_ID] → Open goedkeuringsposten[approverID]

### Openstaande inkooporders
- paginafilter verwijderd: AankoopPosten[Document Nr.] (bestond niet; filterde niets)
- paginafilter verwijderd: AankoopPosten[Created_By] (bestond niet; filterde niets)
- **slicer** (e6ed95b80d89bc857640): Open goedkeuringsposten[Approver_ID] → Open goedkeuringsposten[approverID]

### Overzicht Bonus
- **multiRowCard** «Potentieel» (1a423b58c72e08088840): visualfilter verwijderd: ProjectenNAV[JobKey] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **slicer** (1ffc5b49a2256900ab07): datumhiërarchie Bonusprojecten[Datum CA Hoofdproject].Maand → Bonusprojecten[maand_ca_hoofdproject]; visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **pivotTable** «Omzet» (4f4c8de0ca0dea0084b0): visualfilter verwijderd: ProjectenNAV[JobKey] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Extra_Status_Hoofdproject] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **tableEx** «Commercieel afgesloten projecten» (a200ffed9d9615e5b838): visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **slicer** (d5078d0170013eee5009): visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **slicer** (ddd114de570b927b72d7): datumhiërarchie Bonusprojecten[Datum CA Hoofdproject].Jaar → Bonusprojecten[jaar_ca_hoofdproject]; bewaarde selectie op automatische datumtabel → Bonusprojecten
- **tableEx** «Afgesloten herstellingen» (fdabe23b6ea0089dc8a3): visualfilter verwijderd: ProjectenNAV[JobKey] (bestond niet; filterde niets); visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)

### Overzicht Bonus BUM
- **slicer** (1a3c22054d961468d779): datumhiërarchie Bonusprojecten[Datum CA Hoofdproject].Jaar → Bonusprojecten[jaar_ca_hoofdproject]; bewaarde selectie op automatische datumtabel → Bonusprojecten
- **slicer** (2c24c9025ee1d080c41b): datumhiërarchie Bonusprojecten[Datum CA Hoofdproject].Maand → Bonusprojecten[maand_ca_hoofdproject]; bewaarde selectie op automatische datumtabel → Bonusprojecten; visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **slicer** (7d7151fbea313810d164): datumkolom Bonusprojecten[Datum CA Hoofdproject] (niveau Jaar) → Bonusprojecten[jaar_ca_hoofdproject]
- **slicer** (807a9f1f0011506a5d2e): datumkolom Bonusprojecten[Datum CA Hoofdproject] (niveau Maand) → Bonusprojecten[maand_ca_hoofdproject]; visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)
- **tableEx** «Commercieel afgesloten projecten» (bf4df9c94b7347fe9a3a): visualfilter verwijderd: ProjectenNAV[Datum_Commercieel_Afgesloten_H] (bestond niet; filterde niets)

### Overzicht Kosten / Budget
- paginafilter verwijderd: ProjectenNAV[Job_Type_Description] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Klantnaam] (bestond niet; filterde niets)
- paginafilter verwijderd: Vorderingsstaten[StatusID] (bestond niet; filterde niets)

### Overzicht Materiaal - CA
- paginafilter verwijderd: Middellijst[StatusID] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Extra_Status] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Job_Type_Code] (bestond niet; filterde niets)
- **tableEx** (80f52ca92567997d7647): visualfilter verwijderd: Middellijst[Inkoopstatus] (bestond niet; filterde niets)

### Overzicht Outlet
- paginafilter verwijderd: Open goedkeuringsposten[Document_No] (bestond niet; filterde niets)
- **slicer** (e6ed95b80d89bc857640): Open goedkeuringsposten[Approver_ID] → Open goedkeuringsposten[approverID]

### Overzicht Parket ONO
- paginafilter verwijderd: ProjectenNAV[Extra_Status] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Job_Type_Code] (bestond niet; filterde niets)

### Overzicht Parket OVO
- paginafilter verwijderd: ProjectenNAV[Extra_Status] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Job_Type_Code] (bestond niet; filterde niets)

### Overzicht Plaatsing
- paginafilter verwijderd: ProjectenNAV[Extra_Status_Hoofdproject] (bestond niet; filterde niets)
- **pivotTable** (04f28f571f52045b05ca): Projectie v2[Maand] → Kalender[MonthNameLong]
- **lineClusteredColumnComboChart** «Projectie + Gepresteerde dagen per maand» (ce8a4ecbd605d15b0c05): Projectie v2[Maand] → Kalender[MonthNameLong]; Projectie v2[Jaar] → Kalender[Year]; Measures 1[Gemiddelde vorig Jaar] → Measures 1[Gemiddelde vorig jaar]

### Overzicht Te controleren projecten
- paginafilter verwijderd: Open goedkeuringsposten[Document_No] (bestond niet; filterde niets)
- **slicer** (e6ed95b80d89bc857640): Open goedkeuringsposten[Approver_ID] → Open goedkeuringsposten[approverID]

### Overzicht Trappen
- paginafilter verwijderd: Middellijst[StatusID] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Extra_Status] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Job_Type_Code] (bestond niet; filterde niets)

### Projectposten
- paginafilter verwijderd: ProjectPosten[Budget_Account_Code] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Job_Type_Description] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Klantnaam] (bestond niet; filterde niets)

### Status / Project
- paginafilter verwijderd: ProjectenNAV[Klantnaam] (bestond niet; filterde niets)
- **pivotTable** (fbb16ef7aaa80624ba6d): visualfilter verwijderd: Measures 1[Verwachte kosten] (bestond niet; filterde niets)

### Totaal Projectleider
- paginafilter verwijderd: ProjectenNAV[Job_Type_Description] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Klantnaam] (bestond niet; filterde niets)

### Vooruitgang Kosten / Budget
- paginafilter verwijderd: ProjectenNAV[Job_Type_Description] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Klantnaam] (bestond niet; filterde niets)
- paginafilter verwijderd: ProjectenNAV[Job_Level] (bestond niet; filterde niets)

### Workload
- **slicer** (1c93c263d58b6de301e0): Projecten[Productgroep] → ProjectenNAV[Productgroep]; filter toegevoegd: ProjectenNAV[is_workload_project] = waar (vervangt de tabel Projecten)
- **clusteredColumnChart** «Aantal projecten in uitvoering» (d3305d57d465706805c0): Kalender[Aantal projecten in uitvoering] → Measures 1[Aantal projecten in uitvoering]
- **clusteredColumnChart** «Opstarten per maand» (e272bd7a0d56210305ca): datumhiërarchie Projecten[Datum Opstart].Maand → ProjectenNAV[maandnaam_opstart]; datumhiërarchie Projecten[Datum Opstart].Jaar → ProjectenNAV[jaar_opstart]; Projecten[Projectnummer] → ProjectenNAV[Projectnummer]; opmaak per Datum Opstart (jaar_opstart) behouden; bewaarde selectie op automatische datumtabel → ProjectenNAV; filter toegevoegd: ProjectenNAV[is_workload_project] = waar (vervangt de tabel Projecten)
- **clusteredColumnChart** «Aantal Plaatsers/OA ingepland per maand» (f9bc492a3400fb472570): datumhiërarchie Projectie Planning[Datum].Maand → Kalender[MonthNameLong]; datumhiërarchie Projectie Planning[Datum].Jaar → Kalender[Year]; opmaak per Datum (Year) behouden

## Niet aangepast: nog na te kijken (geen duidelijke tegenhanger)

### Goed te keuren Facturen
- tableEx (d34787b6e61087ee25dd): Open goedkeuringsposten[Amount]
- tableEx (d34787b6e61087ee25dd): Open goedkeuringsposten[Job_No]
- tableEx (d34787b6e61087ee25dd): Open goedkeuringsposten[Pay_to_Name]
- tableEx (d34787b6e61087ee25dd): Open goedkeuringsposten[Vervaldatum Contantkorting]
- tableEx (d34787b6e61087ee25dd): Open goedkeuringsposten[Vervaldatum Factuur]
