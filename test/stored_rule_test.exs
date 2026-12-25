Code.require_file("test/support/stored_rule_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.StoredRuleTest do
  # A data rule holds for the row as it is stored, on DuckDB.
  use ExUnit.Case, async: true
  use SelectoTest.StoredRuleCases, reads: false

  setup_all do
    {:ok, connection} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")
    on_exit(fn -> SelectoDBDuckDB.Adapter.disconnect(connection) end)
    %{db: %{adapter: SelectoDBDuckDB.Adapter, connection: connection}}
  end
end
