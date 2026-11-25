[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[BindToDefaultDestination = true]
shared vp_planning_werk = let
  Source = Excel.Workbook(Value.ReplaceMetadata(Binary.Buffer(Web.Contents("https://fr02.visual-planning.com/woodstock/eventexport.do?PLANNING=WOODSTOXX_V0&EXPORT=4369-ADC5-6B4C-D95C-A1E7-9CAA-AFBC-032E")), []), null, true),
  #"Navigation 1" = Table.First(Table.SelectRows(Source, each [Kind] = "Sheet"))[Data],
  #"Promoted headers" = Table.PromoteHeaders(#"Navigation 1", [PromoteAllScalars = true]),
  #"Column names" = Table.ColumnNames(#"Promoted headers"),
  #"Value to text" = (v as any) as nullable text => if v = null then null else if v is datetime then DateTime.ToText(v, [Format = "yyyy-MM-dd HH:mm:ss", Culture = "en-US"]) else if v is date then Date.ToText(v, [Format = "yyyy-MM-dd", Culture = "en-US"]) else if v is time then Time.ToText(v, [Format = "HH:mm:ss", Culture = "en-US"]) else if v is logical then (if v then "true" else "false") else if v is number then Number.ToText(v, null, "en-US") else Text.From(v, "en-US"),
  #"Error to text" = (e as record) as text => let m = e[Message], code = Text.BetweenDelimiters(m, "'", "'") in if code <> "" then code else m,
  #"Rows as text" = Table.TransformRows(#"Promoted headers", (r) => Record.FromList(List.Transform(#"Column names", (c) => let x = try Record.Field(r, c) in if x[HasError] then #"Error to text"(x[Error]) else #"Value to text"(x[Value])), #"Column names")),
  #"Table as text" = Table.FromRecords(#"Rows as text", Table.ColumnNames(#"Promoted headers"), MissingField.UseNull),
  #"Changed column type" = Table.TransformColumnTypes(#"Table as text", List.Transform(#"Column names", each {_, type text}))
in
  #"Changed column type";
[BindToDefaultDestination = true]
shared vp_visual_planning = let
  Source = Csv.Document(Web.Contents("https://fr02.visual-planning.com/woodstock/eventexport.do?PLANNING=WOODSTOXX_V0&EXPORT=69EC-1399-5A87-C760-1599-B898-5612-622A"), [Delimiter = ";", Columns = 12, Encoding = 1252, QuoteStyle = QuoteStyle.None]),
  #"Promoted headers" = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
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
