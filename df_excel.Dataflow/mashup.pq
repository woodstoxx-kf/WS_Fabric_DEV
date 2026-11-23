[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
// Excel-bronnen -> lh_bronze.bronze (ruwe kopie).
// Bron: levertermijnen-.xlsm op SharePoint Projectleiding, rechtstreeks via het bestandspad (Web.Contents).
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
  // Rechtstreeks pad naar het bestand (toegang op bestandsniveau volstaat; geen navigatie via site of mappen).
  // Verbinding: type Web, Organizational account. Bij een nieuwe versie van het bestand (andere datum in de naam)
  // moet dit pad aangepast worden.
  Bron = Web.Contents("https://woodstoxx.sharepoint.com/sites/Projectleiding/Data/Projectleiding%201.0%20-%20in%20opbouw/Interne%20projectleiding/Binnenwerken%20(specifiek)/Woodstoxx_levertermijnen_Afwerkingen_Parket_Versie4_04_11_2026.xlsm"),
  Werkboek = Excel.Workbook(Bron, null, true)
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
