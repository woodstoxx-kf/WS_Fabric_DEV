[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Query_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared bc_users = let
  Source = OData.Feed("https://api.businesscentral.dynamics.com/v2.0/7552929b-671b-48ac-9381-c04bd1f931e7/Woodstoxx_Live/ODataV4/Company('Belgiqa Sales')/PBI_Users", null, [Implementation = "2.0"])
in
  Source;
shared Query_DataDestination = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "6b03991e-820c-4f8b-a8b3-2a5254e310a4"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "6e01ce55-fc46-4f7c-ae2c-e8b5ca910b4b"]}[Data],
  Navigation_3 = Navigation_2{[Id = "bronze", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "PBI_Users", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
