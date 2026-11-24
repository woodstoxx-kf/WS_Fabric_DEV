[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[BindToDefaultDestination = true]
shared xl_productietermijn = let
  Source = Excel.Workbook(Web.Contents("https://woodstoxx.sharepoint.com/sites/Projectleiding/Data/Projectleiding%201.0%20-%20in%20opbouw/Interne%20projectleiding/Binnenwerken%20(specifiek)/Woodstoxx_levertermijnen_Afwerkingen_Parket_Versie4_04_11_2026.xlsm"), null, true),
  #"Navigation 1" = Source{[Item = "Productietermijn", Kind = "Table"]}[Data],
  #"Changed column type" = Table.TransformColumnTypes(#"Navigation 1", {{"Afwerking", type text}, {"Productietermijn in werkdagen", Int64.Type}, {"Datum levering WXX", type date}}),
  #"Other columns" = List.Difference(Table.ColumnNames(#"Changed column type"), {"Afwerking", "Productietermijn in werkdagen", "Datum levering WXX"}),
  #"Changed column type 1" = Table.TransformColumnTypes(#"Changed column type", List.Transform(#"Other columns", each {_, type text})),
  #"Replaced errors" = Table.ReplaceErrorValues(#"Changed column type 1", List.Transform(Table.ColumnNames(#"Changed column type 1"), each {_, null}))
in
  #"Replaced errors";
[BindToDefaultDestination = true]
shared xl_feestdagen = let
  Source = Excel.Workbook(Web.Contents("https://woodstoxx.sharepoint.com/sites/Projectleiding/Data/Projectleiding%201.0%20-%20in%20opbouw/Interne%20projectleiding/Binnenwerken%20(specifiek)/Woodstoxx_levertermijnen_Afwerkingen_Parket_Versie4_04_11_2026.xlsm"), null, true),
  #"Navigation 1" = Source{[Item = "Feestdagen&verlof", Kind = "Sheet"]}[Data],
  #"Promoted headers" = Table.PromoteHeaders(#"Navigation 1", [PromoteAllScalars = true]),
  #"Changed column type" = Table.TransformColumnTypes(#"Promoted headers", {{"Feestdagen", type date}, {"Feestdagen verweerde kleuren", type date}}),
  #"Other columns" = List.Difference(Table.ColumnNames(#"Changed column type"), {"Feestdagen", "Feestdagen verweerde kleuren"}),
  #"Changed column type 1" = Table.TransformColumnTypes(#"Changed column type", List.Transform(#"Other columns", each {_, type text})),
  #"Replaced errors" = Table.ReplaceErrorValues(#"Changed column type 1", List.Transform(Table.ColumnNames(#"Changed column type 1"), each {_, null}))
in
  #"Replaced errors";
shared DefaultDestination = let
  Source = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  #"Navigation 1" = Source{[workspaceId = "6b03991e-820c-4f8b-a8b3-2a5254e310a4"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "bronze", ItemKind = "Schema"]}[Data]
in
  #"Navigation 3";
