Code.require_file("test/support/several_tenants_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.SeveralTenantsCasesTest do
  use ExUnit.Case, async: true
  use SelectoTest.SeveralTenantsCases

  setup do
    {:ok, connection} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")
    db = %{adapter: SelectoDBDuckDB.Adapter, connection: connection}
    {:ok, _} = db.adapter.execute(connection, "CREATE SEQUENCE new_ids START 9000", [], [])
    id = "INTEGER DEFAULT (nextval('new_ids'))"
    %{db: Map.merge(db, %{name: :duckdb, id: id, text: "TEXT"})}
  end
end
