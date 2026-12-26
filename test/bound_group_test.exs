Code.require_file("test/support/bound_group_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.BoundGroupTest do
  # Groups by expressions with values of the query, on DuckDB.
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.Adapter
  alias SelectoTest.BoundGroupCases

  test "a grouped expression may hold values of the query" do
    {:ok, connection} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Duckdbex.release(connection) end)

    for statement <- BoundGroupCases.statements(),
        do: {:ok, _} = Adapter.execute(connection, statement, [], [])

    BoundGroupCases.check(Adapter, connection, BoundGroupCases.plain())
    BoundGroupCases.check(Adapter, connection, BoundGroupCases.subtotals())
  end
end
