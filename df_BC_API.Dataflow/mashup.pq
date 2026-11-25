[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[BindToDefaultDestination = true]
shared cmfrtAPICalcSaveReduced = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPICalcSaveReduced", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPICustLedgerEntries = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPICustLedgerEntries", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPICustomers = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPICustomers", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIDetailedCustLedgers = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIDetailedCustLedgers", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIItemLedgerEntries = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIItemLedgerEntries", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIItemCategories = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIItemCategories", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIItems = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIItems", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIJobExtended = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIJobExtended", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIJobLedgerEntries = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIJobLedgerEntries", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIJobMeasureStates = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIJobMeasureStates", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIJobPlanningLinesCalcExt = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIJobPlanningLinesCalcExt", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIJobTasks = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIJobTasks", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIProgressStateVersions = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIProgressStateVersions", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIPurchaseHeaders = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIPurchaseHeaders", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIPurchaseLines = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIPurchaseLines", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPIResources = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPIResources", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPISalesCrMemoHeaders = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPISalesCrMemoHeaders", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtAPISalesInvoiceHeaders = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtAPI/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtAPISalesInvoiceHeaders", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtapiwdsApprovalEntrys = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtWDS/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtapiwdsApprovalEntrys", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtWDSContacts = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtWDS/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtWDSContacts", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtWDSJobExtended = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtWDS/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtWDSJobExtended", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtWDSJobPlanningLines = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtWDS/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtWDSJobPlanningLines", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
  #"Any to text" = Table.TransformColumns(#"Datetimezone to UTC", List.Transform(Table.SelectRows(Table.Schema(#"Datetimezone to UTC"), each [Kind] = "any")[Name], (c) => {c, each if _ = null then null else try Text.From(_, "en-US") otherwise null, type nullable text}))
in
  #"Any to text";
[BindToDefaultDestination = true]
shared cmfrtWDSSalesHeaders = let
  Source = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, "v2.0", [UseReadOnlyReplica = null, AcceptLanguage = null, Timeout = null, ODataMaxPageSize = null]),
  #"Navigation 1" = Source{[Name = "WOODSTOXX_LIVE"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Name = "Woodstoxx"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Name = "Advanced"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "astena/cmfrtWDS/v2.0"]}[Data],
  #"Navigation 5" = #"Navigation 4"{[Name = "cmfrtWDSSalesHeaders", Signature = "table"]}[Data],
  #"Datetimezone to UTC" = Table.TransformColumns(#"Navigation 5", List.Transform(Table.SelectRows(Table.Schema(#"Navigation 5"), each [Kind] = "datetimezone")[Name], (c) => {c, each if _ = null then null else DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)), type nullable datetime})),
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
