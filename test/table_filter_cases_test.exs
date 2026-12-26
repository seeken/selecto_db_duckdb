Code.require_file("test/support/table_filter_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.TableFilterCasesTest do
  # Tables that state filters of their own, on DuckDB.
  use ExUnit.Case, async: true
  # DuckDB has no JSON for collections, nor for the rows below a written one.
  @collections [
    "collection",
    "collection of the join table",
    "collection of a table through a join table"
  ]
  use SelectoTest.TableFilterCases, without: [:nested | Enum.map(@collections, &{:read, &1})]

  setup do
    {:ok, connection} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")
    db = %{connection: connection, adapter: SelectoDBDuckDB.Adapter}
    FilterCases.fill(db)
    %{db: db}
  end
end
