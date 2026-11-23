[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
// Excel-bronnen -> lh_bronze.bronze (ruwe kopie).
// Bron via de SharePoint-connector (verbinding op siteniveau: https://woodstoxx.sharepoint.com/sites/Projectleiding).
// Enkel technische stappen: koprij promoveren (bladen), bekende kolommen typeren zoals in het model,
// overige kolommen als tekst (een Lakehouse-tabel kan geen kolommen van type 'any' opslaan).
// Nog toe te voegen zodra de bestanden van de persoonlijke OneDrive verhuisd zijn:
//   xl_betaalde_bonus  (BetaaldeBonussen.xlsx, tabel BetaaldeBonus)
//   xl_facturen_dbfact (factuurdata 18-19.xlsx, tabel Tabel2)
shared TypeerRest = (t as table, bekend as list) as table =>
  let
    Getypeerd = Table.TransformColumnTypes(t, bekend),
    Rest = List.Difference(Table.ColumnNames(Getypeerd), List.Transform(bekend, each _{0})),
    AllesGetypeerd = Table.TransformColumnTypes(Getypeerd, List.Transform(Rest, each {_, type text}))
  in
    AllesGetypeerd;
shared LevertermijnenWorkbook = let
  // Map: Data > Projectleiding 1.0 - in opbouw > Interne projectleiding > Binnenwerken (specifiek)
  Site = SharePoint.Contents("https://woodstoxx.sharepoint.com/sites/Projectleiding", [ApiVersion = 15]),
  Bibliotheek = Site{[Name = "Data"]}[Content],
  Map1 = Bibliotheek{[Name = "Projectleiding 1.0 - in opbouw"]}[Content],
  Map2 = Map1{[Name = "Interne projectleiding"]}[Content],
  Map3 = Map2{[Name = "Binnenwerken (specifiek)"]}[Content],
  // De bestandsnaam bevat versie en datum (nu ..._Versie4_04_11_2026.xlsm): neem de meest recent gewijzigde versie,
  // zodat een nieuwe versie van het bestand de load niet breekt.
  Kandidaten = Table.SelectRows(Map3, each Text.StartsWith([Name], "Woodstoxx_levertermijnen_Afwerkingen_Parket") and Text.Lower([Extension]) = ".xlsm"),
  Recentste = Table.First(Table.Sort(Kandidaten, {{"Date modified", Order.Descending}})),
  Werkboek = Excel.Workbook(Recentste[Content], null, true)
in
  Werkboek;
[BindToDefaultDestination = true]
shared xl_productietermijn = let
  Productietermijn = LevertermijnenWorkbook{[Item = "Productietermijn", Kind = "Table"]}[Data],
  Typed = TypeerRest(Productietermijn, {{"Afwerking", type text}, {"Productietermijn in werkdagen", Int64.Type}, {"Datum levering WXX", type date}})
in
  Typed;
[BindToDefaultDestination = true]
shared xl_feestdagen = let
  Blad = LevertermijnenWorkbook{[Item = "Feestdagen&verlof", Kind = "Sheet"]}[Data],
  Headers = Table.PromoteHeaders(Blad, [PromoteAllScalars = true]),
  Typed = TypeerRest(Headers, {{"Feestdagen", type date}, {"Feestdagen verweerde kleuren", type date}})
in
  Typed;
shared DefaultDestination = let
  Source = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  #"Navigation 1" = Source{[workspaceId = "6b03991e-820c-4f8b-a8b3-2a5254e310a4"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "bronze", ItemKind = "Schema"]}[Data]
in
  #"Navigation 3";
