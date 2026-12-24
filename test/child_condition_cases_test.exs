Code.require_file("test/support/child_condition_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.ChildConditionCasesTest do
  # Children written through an association that takes only some of them, on DuckDB.
  use ExUnit.Case, async: true
  use SelectoTest.ChildConditionCases, counts: false, without: [:nested_upserts]

  setup_all do
    {:ok, connection} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")
    # The rows that a write leaves are found again by the primary key alone.
    db = %{adapter: SelectoDBDuckDB.Adapter, connection: connection, keys: "PRIMARY KEY (id)"}
    {:ok, _} = db.adapter.execute(connection, "CREATE SEQUENCE line_ids START 1000", [], [])
    %{db: Map.put(db, :id, "INTEGER NOT NULL DEFAULT (nextval('line_ids'))")}
  end
end
