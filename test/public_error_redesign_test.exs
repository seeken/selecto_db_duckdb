defmodule SelectoDBDuckDB.Adapter.PublicErrorRedesignTest do
  use ExUnit.Case, async: false

  alias SelectoDBDuckDB.Adapter, as: Adapter

  test "normalization exposes code independently of its error family" do
    refusal = %Selecto.Error{
      type: :validation_error,
      message: "trusted tenant scope is required",
      details: %{code: :missing_tenant_scope}
    }

    assert %Selecto.Error{code: :missing_tenant_scope, type: :validation_error} =
             normalized = Adapter.normalize_error(refusal)

    assert normalized.details == refusal.details
    assert Adapter.normalize_error(normalized) == normalized
  end

  test "external unknown codes remain strings without interning atoms" do
    # Warm normalization before counting atoms created by unrelated module loading.
    Adapter.normalize_error(%Selecto.Error{type: :validation_error, details: %{}})

    codes =
      for index <- 1..100,
          do: "external_adapter_code_#{index}_#{System.unique_integer([:positive])}"

    Adapter.normalize_error(%Selecto.Error{
      type: :validation_error,
      details: %{code: "warm_external_code"}
    })

    for code <- codes do
      assert_raise ArgumentError, fn -> :erlang.binary_to_existing_atom(code, :utf8) end
    end

    before_count = :erlang.system_info(:atom_count)

    for code <- codes do
      error = %Selecto.Error{type: :validation_error, message: "refused", details: %{code: code}}
      assert %Selecto.Error{code: ^code} = Adapter.normalize_error(error)
    end

    after_count = :erlang.system_info(:atom_count)

    for code <- codes do
      assert_raise ArgumentError, fn -> :erlang.binary_to_existing_atom(code, :utf8) end
    end

    assert after_count == before_count
  end

  test "a statement that DuckDB does not implement is a missing feature, not a failure" do
    {:ok, connection} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Duckdbex.release(connection) end)

    for table <- ~w(a b),
        do: Adapter.execute(connection, "CREATE TABLE #{table} (id INTEGER)", [], [])

    statement =
      "SELECT a.id FROM a LEFT JOIN b ON EXISTS (SELECT 1 FROM b c WHERE c.id = a.id AND c.id = b.id)"

    assert {:error, "Not implemented Error" <> _ = reason} =
             Adapter.execute(connection, statement, [], [])

    assert %Selecto.Error{type: :validation_error, details: details} =
             error = Selecto.Error.from_driver(reason, Adapter.normalize_error(reason))

    assert %{reason: :unsupported_feature, unsupported_feature: :statement} = details
    refute inspect(error) =~ "non-inner"
  end

  test "a constraint error has its class, however a value reads" do
    {:ok, connection} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Duckdbex.release(connection) end)

    for statement <- [
          "CREATE TABLE a (id VARCHAR PRIMARY KEY, n INTEGER CHECK (n > 0))",
          "CREATE TABLE b (id INTEGER NOT NULL, a VARCHAR REFERENCES a (id))",
          "INSERT INTO a VALUES ('NOT NULL constraint', 1)"
        ],
        do: assert({:ok, _} = Adapter.execute(connection, statement, [], []))

    for {category, statement} <- [
          unique_violation: "INSERT INTO a VALUES ('NOT NULL constraint', 1)",
          unique_violation: "INSERT INTO a VALUES ('x', 1), ('x', 1)",
          check_violation: "INSERT INTO a VALUES ('x', 0)",
          not_null_violation: "INSERT INTO b VALUES (NULL, NULL)",
          foreign_key_violation: "INSERT INTO b VALUES (1, 'Duplicate key')"
        ] do
      assert {:error, reason} = Adapter.execute(connection, statement, [], [])
      assert %{details: %{category: ^category}} = Adapter.normalize_error(reason)
    end
  end

  test "adapter rollback preserves an opaque reason after undoing writes" do
    {:ok, connection} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Duckdbex.release(connection) end)

    assert {:ok, _} =
             Adapter.execute(connection, "CREATE TABLE redesign_rollback (id INTEGER)", [], [])

    before_rows = Adapter.execute(connection, "SELECT id FROM redesign_rollback", [], [])
    reason = {:selecto_callback_failure, make_ref(), :throw, {:host, self()}, []}

    assert {:error, ^reason} =
             Adapter.transaction(
               connection,
               fn tx ->
                 assert {:ok, _} =
                          Adapter.execute(tx, "INSERT INTO redesign_rollback VALUES (1)", [], [])

                 Adapter.rollback(tx, reason)
               end,
               []
             )

    assert Adapter.execute(connection, "SELECT id FROM redesign_rollback", [], []) == before_rows
  end
end
