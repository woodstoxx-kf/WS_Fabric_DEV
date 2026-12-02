[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Woodstoxx Care_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared #"Woodstoxx Care" = let
  Source = SharePoint.Tables("https://woodstoxx.sharepoint.com", [Implementation = "2.0", ViewMode = "All"]),
  #"Navigation 1" = Source{[Id = "e20d076b-74b4-4b7f-a963-600452cc053b"]}[Items],
  #"Expanded Toegewezen aan" = Table.ExpandTableColumn(#"Navigation 1", "Toegewezen aan", {"id", "title", "email"}, {"id.1", "title", "email"}),
  #"Renamed columns" = Table.RenameColumns(#"Expanded Toegewezen aan", {{"id.1", "id.Toegewezen_aan"}, {"title", "Toegewezen aan"}}),
  #"Expanded Gemaakt door" = Table.ExpandListColumn(#"Renamed columns", "Gemaakt door"),
  #"Expanded Gemaakt door 1" = Table.ExpandRecordColumn(#"Expanded Gemaakt door", "Gemaakt door", {"id"}, {"id.1"}),
  #"Renamed columns 1" = Table.RenameColumns(#"Expanded Gemaakt door 1", {{"id.1", "id.Gemaakt_door"}}),
  #"Expanded Gewijzigd door" = Table.ExpandListColumn(#"Renamed columns 1", "Gewijzigd door"),
  #"Expanded Gewijzigd door 1" = Table.ExpandRecordColumn(#"Expanded Gewijzigd door", "Gewijzigd door", {"id"}, {"id.1"}),
  #"Renamed columns 2" = Table.RenameColumns(#"Expanded Gewijzigd door 1", {{"id.1", "id.Gewijzigd_door"}}),
  #"Changed column type" = Table.TransformColumnTypes(#"Renamed columns 2", {{"Probleem", type text}, {"id.Toegewezen_aan", Int64.Type}, {"Toegewezen aan", type text}, {"email", type text}, {"Afbeeldingen", type text}, {"Probleem geregistreerd door", type text}, {"Inhoudstype", type text}, {"id.Gemaakt_door", Int64.Type}, {"id.Gewijzigd_door", Int64.Type}, {"Bewerken", type text}, {"Type", type text}, {"Aantal onderliggende objecten", Int64.Type}, {"Aantal onderliggende mappen", Int64.Type}, {"Labelinstelling", type text}, {"Retentielabel", type text}, {"Retentielabel toegepast", type text}, {"Label is toegepast door", type text}, {"Item is een record", type text}, {"App gemaakt door", type text}, {"App gewijzigd door", type text}}),
  #"Datetimezone to UTC" = Table.TransformColumns(#"Changed column type", List.Transform(Table.SelectRows(Table.Schema(#"Changed column type"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
shared #"Woodstoxx Care_DataDestination" = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "6b03991e-820c-4f8b-a8b3-2a5254e310a4"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b"]}[Data],
  Navigation_3 = Navigation_2{[Id = "bronze", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "Woodstoxx Care", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Woodstoxx Onderhoud_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared #"Woodstoxx Onderhoud" = let
  // SharePoint-lijst Care Onderhoud. Bronze = ruwe kopie; enkel technische stappen zodat Delta het kan opslaan.
  // De business-logica uit het model (O-Nummer -> C-nummer, Titel -> Probleem, Type aanvraag = "Onderhoud",
  // append op Woodstoxx Care) gebeurt in silver.
  Source = SharePoint.Tables("https://woodstoxx.sharepoint.com", [Implementation = "2.0", ViewMode = "All"]),
  #"Navigation 1" = Source{[Id = "0eb51955-87f5-4efe-a07b-5c02e7a1e654"]}[Items],
  #"Expanded Gemaakt door" = Table.ExpandListColumn(#"Navigation 1", "Gemaakt door"),
  #"Expanded Gemaakt door 1" = Table.ExpandRecordColumn(#"Expanded Gemaakt door", "Gemaakt door", {"id"}, {"id.Gemaakt_door"}),
  #"Expanded Gewijzigd door" = Table.ExpandListColumn(#"Expanded Gemaakt door 1", "Gewijzigd door"),
  #"Expanded Gewijzigd door 1" = Table.ExpandRecordColumn(#"Expanded Gewijzigd door", "Gewijzigd door", {"id"}, {"id.Gewijzigd_door"}),
  // Overige geneste kolommen (list/record/table) kan een Lakehouse-tabel niet opslaan: verwijderen.
  ComplexColumns = List.Select(
    Table.ColumnNames(#"Expanded Gewijzigd door 1"),
    (c) => List.AnyTrue(List.Transform(
      List.FirstN(Table.Column(#"Expanded Gewijzigd door 1", c), 1000),
      each _ is list or _ is record or _ is table))),
  #"Removed complex columns" = Table.RemoveColumns(#"Expanded Gewijzigd door 1", ComplexColumns),
  #"Changed column type" = Table.TransformColumnTypes(#"Removed complex columns", {{"id.Gemaakt_door", Int64.Type}, {"id.Gewijzigd_door", Int64.Type}}),
  #"Datetimezone to UTC" = Table.TransformColumns(#"Changed column type", List.Transform(Table.SelectRows(Table.Schema(#"Changed column type"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
shared #"Woodstoxx Onderhoud_DataDestination" = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "6b03991e-820c-4f8b-a8b3-2a5254e310a4"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b"]}[Data],
  Navigation_3 = Navigation_2{[Id = "bronze", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "Woodstoxx Onderhoud", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
