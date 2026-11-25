[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[BindToDefaultDestination = true]
shared Account = let
  Source = Salesforce.Data("https://login.salesforce.com/", [ApiVersion = 48]),
  #"Navigation 1" = Source{[Name = "Account"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 1", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 1"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared #"Klantentevredenheid Submission" = let
  Source = Salesforce.Data("https://login.salesforce.com/", [ApiVersion = 48]),
  #"Navigation 1" = Source{[Name = "Klantentevredenheid_Submission__c"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 1", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 1"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared Opportunity = let
  Source = Salesforce.Data("https://login.salesforce.com/", [ApiVersion = 48]),
  #"Navigation 1" = Source{[Name = "Opportunity"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 1", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 1"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared #"Opportunity Field History" = let
  Source = Salesforce.Data("https://login.salesforce.com/", [ApiVersion = 48]),
  #"Navigation 1" = Source{[Name = "OpportunityFieldHistory"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 1", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 1"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared Quote = let
  Source = Salesforce.Data("https://login.salesforce.com/", [ApiVersion = 48]),
  #"Navigation 1" = Source{[Name = "Quote"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 1", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 1"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
shared DefaultDestination = let
  Source = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  #"Navigation 1" = Source{[workspaceId = "6b03991e-820c-4f8b-a8b3-2a5254e310a4"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "bronze", ItemKind = "Schema"]}[Data]
in
  #"Navigation 3";
