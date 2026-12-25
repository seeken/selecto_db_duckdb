Code.require_file("test/support/tenant_bytes_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBDuckDB.TenantBytesTest do
  use ExUnit.Case, async: true

  use SelectoTest.TenantBytesCases, database: "duckdb"

  setup do
    {:ok, connection} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")
    %{db: %{adapter: SelectoDBDuckDB.Adapter, connection: connection}}
  end
end
