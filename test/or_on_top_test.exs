Code.require_file("test/support/or_on_top_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.OrOnTopTest do
  # A condition with an OR on top lifts no limit, on DuckDB.
  use ExUnit.Case, async: true
  # It writes no graph whose root has nothing to change, as these are.
  use SelectoTest.OrOnTopCases, without: [:graphs]

  setup_all do
    {:ok, connection} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")
    %{db: %{adapter: SelectoDBDuckDB.Adapter, connection: connection}}
  end
end
