Code.require_file("test/support/owned_pairing_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.OwnedPairingCasesTest do
  use ExUnit.Case, async: true

  use SelectoTest.OwnedPairingCases,
    without: ["collection", "collection two", "notes collection", "retarget lines, collection"]

  setup do
    {:ok, connection} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")
    %{db: %{adapter: SelectoDBDuckDB.Adapter, connection: connection}}
  end
end
