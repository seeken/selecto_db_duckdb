defmodule SelectoDBDuckDB.CommitOutcomeTest do
  # DuckDB runs in this process and answers COMMIT, unless another error, such
  # as a failed disk write, stops it on the way. Needs no server.
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.Adapter

  @fatal "FATAL Error: Failed to write the log of /secret/path"

  test "a conflict at COMMIT is a refusal, and the connection is usable" do
    {:ok, database} = Duckdbex.open(":memory:")
    {:ok, first} = Duckdbex.connection(database)
    {:ok, second} = Duckdbex.connection(database)

    sql(first, "CREATE TABLE orders (id INTEGER PRIMARY KEY, tenant_id INTEGER)")

    # The first of the two to commit wins.
    assert {:error, reason} =
             Adapter.transaction(first, fn _tx ->
               sql(first, "INSERT INTO orders VALUES (1, 7)")
               {:ok, _result} = insert(engine(second), 1)
               {:ok, :done}
             end)

    assert reason =~ "Failed to commit"
    assert sql(first, "SELECT count(*) FROM orders") == [[1]]
    assert {:ok, _result} = insert(engine(first), 2)
  end

  test "an error that is no refusal of COMMIT leaves the outcome unknown" do
    for reason <- [@fatal, "INTERNAL Error: secret", "IO Error: secret", {:exit, :secret}] do
      assert Adapter.commit_error(reason, []) == Selecto.Error.transaction_outcome_unknown()
      # The end of a read's own transaction has nothing to save.
      assert Adapter.commit_error(reason, selecto_read_transaction: true) == reason
    end

    for reason <- ["TransactionContext Error: Failed to commit: conflict", "Constraint Error: x"],
        do: assert(Adapter.commit_error(reason, []) == reason)
  end

  defp insert(engine, id),
    do: engine |> Selecto.write() |> SelectoUpdato.insert(%{id: id}) |> SelectoUpdato.execute()

  defp sql(connection, statement) do
    {:ok, result} = Adapter.execute(connection, statement, [], [])
    result.rows
  end

  defp engine(connection) do
    columns = %{id: :integer, tenant_id: :integer}

    %{
      name: "Orders",
      source: %{
        source_table: "orders",
        primary_key: :id,
        tenant_field: :tenant_id,
        fields: Map.keys(columns),
        columns: Map.new(columns, fn {name, type} -> {name, %{type: type}} end),
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{insert: %{enabled: true}},
        fields: Map.new(columns, fn {name, _} -> {name, %{insertable: true}} end),
        scope: %{tenant: %{required: true, field: :tenant_id}}
      }
    }
    |> Selecto.configure!(connection, adapter: Adapter)
    |> Selecto.with_tenant(7)
  end
end
