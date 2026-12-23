Code.require_file("test/support/parent_type_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.ParentTypeCasesTest do
  # A key that names a row of one table or another by a type column, on DuckDB.
  use ExUnit.Case, async: true
  use SelectoTest.ParentTypeCases, counts: false, without: [:nested_upserts, :expressions]

  setup_all do
    {:ok, connection} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")
    db = %{adapter: SelectoDBDuckDB.Adapter, connection: connection}
    {:ok, _} = db.adapter.execute(connection, "CREATE SEQUENCE note_ids START 1000", [], [])
    Cases.create_tables(db, "INTEGER NOT NULL DEFAULT (nextval('note_ids'))", key: "id")
    %{db: db}
  end
end
