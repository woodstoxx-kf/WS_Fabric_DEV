[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[BindToDefaultDestination = true]
shared xl_productietermijn = let
  Source = Excel.Workbook(Web.Contents("https://woodstoxx.sharepoint.com/sites/Projectleiding/Data/Projectleiding%201.0%20-%20in%20opbouw/Interne%20projectleiding/Binnenwerken%20(specifiek)/Woodstoxx_levertermijnen_Afwerkingen_Parket_Versie4_04_11_2026.xlsm"), null, true),
  #"Navigation 1" = Source{[Item = "Productietermijn", Kind = "Table"]}[Data],
  #"Column names" = Table.ColumnNames(#"Navigation 1"),
  #"Value to text" = (v as any) as nullable text => if v = null then null else if v is datetime then DateTime.ToText(v, [Format = "yyyy-MM-dd HH:mm:ss", Culture = "en-US"]) else if v is date then Date.ToText(v, [Format = "yyyy-MM-dd", Culture = "en-US"]) else if v is time then Time.ToText(v, [Format = "HH:mm:ss", Culture = "en-US"]) else if v is logical then (if v then "true" else "false") else if v is number then Number.ToText(v, null, "en-US") else Text.From(v, "en-US"),
  #"Error to text" = (e as record) as text => let m = e[Message], code = Text.BetweenDelimiters(m, "'", "'") in if code <> "" then code else m,
  #"Rows as text" = Table.TransformRows(#"Navigation 1", (r) => Record.FromList(List.Transform(#"Column names", (c) => let x = try Record.Field(r, c) in if x[HasError] then #"Error to text"(x[Error]) else #"Value to text"(x[Value])), #"Column names")),
  #"Table as text" = Table.FromRecords(#"Rows as text", Table.ColumnNames(#"Navigation 1"), MissingField.UseNull),
  #"Changed column type" = Table.TransformColumnTypes(#"Table as text", List.Transform(#"Column names", each {_, type text}))
in
  #"Changed column type";
[BindToDefaultDestination = true]
shared xl_feestdagen = let
  Source = Excel.Workbook(Web.Contents("https://woodstoxx.sharepoint.com/sites/Projectleiding/Data/Projectleiding%201.0%20-%20in%20opbouw/Interne%20projectleiding/Binnenwerken%20(specifiek)/Woodstoxx_levertermijnen_Afwerkingen_Parket_Versie4_04_11_2026.xlsm"), null, true),
  #"Navigation 1" = Source{[Item = "Feestdagen&verlof", Kind = "Sheet"]}[Data],
  #"Promoted headers" = Table.PromoteHeaders(#"Navigation 1", [PromoteAllScalars = true]),
  #"Column names" = Table.ColumnNames(#"Promoted headers"),
  #"Value to text" = (v as any) as nullable text => if v = null then null else if v is datetime then DateTime.ToText(v, [Format = "yyyy-MM-dd HH:mm:ss", Culture = "en-US"]) else if v is date then Date.ToText(v, [Format = "yyyy-MM-dd", Culture = "en-US"]) else if v is time then Time.ToText(v, [Format = "HH:mm:ss", Culture = "en-US"]) else if v is logical then (if v then "true" else "false") else if v is number then Number.ToText(v, null, "en-US") else Text.From(v, "en-US"),
  #"Error to text" = (e as record) as text => let m = e[Message], code = Text.BetweenDelimiters(m, "'", "'") in if code <> "" then code else m,
  #"Rows as text" = Table.TransformRows(#"Promoted headers", (r) => Record.FromList(List.Transform(#"Column names", (c) => let x = try Record.Field(r, c) in if x[HasError] then #"Error to text"(x[Error]) else #"Value to text"(x[Value])), #"Column names")),
  #"Table as text" = Table.FromRecords(#"Rows as text", Table.ColumnNames(#"Promoted headers"), MissingField.UseNull),
  #"Changed column type" = Table.TransformColumnTypes(#"Table as text", List.Transform(#"Column names", each {_, type text}))
in
  #"Changed column type";
shared DefaultDestination = let
  Source = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  #"Navigation 1" = Source{[workspaceId = "6b03991e-820c-4f8b-a8b3-2a5254e310a4"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "bronze", ItemKind = "Schema"]}[Data]
in
  #"Navigation 3";
