defmodule SelectoDBDuckDB.DecimalRound4bTest do
  use ExUnit.Case, async: false

  alias Selecto.Write.{Batch, Command, Error}
  alias SelectoDBDuckDB.{Adapter, WriteCompiler}

  test "guarded integer Decimal conversions refuse fractions and overflow on every branch" do
    for {types, sql_type, limit} <- [
          {[:integer, "integer"], "INTEGER", 2_147_483_647},
          {[:bigint, "bigint"], "BIGINT", 9_223_372_036_854_775_807}
        ] do
      {:ok, c} = Adapter.connect(database: ":memory:")

      try do
        sql!(c, "CREATE TABLE parents(v #{sql_type}, tenant_id INTEGER)")
        sql!(c, "INSERT INTO parents VALUES(1,42),(2,42),(-2,42),(#{limit},42)")
        sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v #{sql_type})")

        for type <- types,
            branch <- [:insert, :update, :upsert_insert, :upsert_conflict],
            tenant? <- [false, true],
            value <- Enum.map(["1.5", "1.001", "-1.5", "#{limit + 1}"], &Decimal.new/1),
            form <- [value, {:literal, value}, {:context, :v}] do
          reset!(c, branch)
          command = command(branch, form, type, tenant?)

          assert {:error,
                  %Error{type: :invalid_value, details: %{reason: :inexact_guarded_decimal}}} =
                   WriteCompiler.compile(command, context: %{v: value})

          assert {:error, %Error{type: :invalid_value}} =
                   Adapter.execute_write_unsafe(c, command, context: %{v: value})

          assert rows(c) == original_rows(branch)

          # Exact integral Decimals (including trailing zeros) still compare
          # against the original Decimal and store precisely that parent key.
          for exact <- [Decimal.new("2.0"), Decimal.new("-2.00"), Decimal.new(limit)] do
            reset!(c, branch)
            accepted = command(branch, {:context, :v}, type, tenant?)
            assert {:ok, statement} = WriteCompiler.compile(accepted, context: %{v: exact})
            assert_exact_guard(statement, exact)
            assert {:ok, _} = Adapter.execute_write_unsafe(c, accepted, context: %{v: exact})
            assert rows(c) == [[1, Integer.to_string(Decimal.to_integer(exact))]]
          end
        end
      after
        Adapter.disconnect(c)
      end
    end
  end

  test "other declared types cannot round a guarded Decimal into an existing parent" do
    for {types, sql_type, parent_sql, refused, accepted, stored} <- [
          {[:float, "float"], "DOUBLE", "(1.5),(0.1),(9007199254740992)",
           ["0.1", "9007199254740993"], "1.5", "1.5"},
          {[:boolean, "boolean"], "BOOLEAN", "(true),(false)", ["1.5", "2", "-1"], "1.0", "true"}
        ] do
      {:ok, c} = Adapter.connect(database: ":memory:")

      try do
        sql!(c, "CREATE TABLE parents(v #{sql_type})")
        sql!(c, "INSERT INTO parents VALUES #{parent_sql}")
        sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v #{sql_type})")

        for type <- types, branch <- [:insert, :update, :upsert_insert, :upsert_conflict] do
          for text <- refused, form <- [:direct, :literal, :context] do
            reset!(c, branch)
            value = Decimal.new(text)

            input =
              case form do
                :direct -> value
                :literal -> {:literal, value}
                :context -> {:context, :v}
              end

            cmd = command(branch, input, type, false)

            assert {:error, %Error{type: :invalid_value}} =
                     Adapter.execute_write_unsafe(c, cmd, context: %{v: value})

            assert rows(c) == original_rows(branch, sql_type)
          end

          reset!(c, branch)
          value = Decimal.new(accepted)
          cmd = command(branch, value, type, false)
          assert {:ok, statement} = WriteCompiler.compile(cmd, [])
          assert_exact_guard(statement, value)
          assert {:ok, _} = Adapter.execute_write_unsafe(c, cmd, [])
          assert rows(c) == [[1, stored]]
        end
      after
        Adapter.disconnect(c)
      end
    end
  end

  test "untyped and unmapped guards retain exact Decimals and failed batches leave no rows" do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)
    sql!(c, "CREATE TABLE parents(v DECIMAL(10,2))")
    sql!(c, "INSERT INTO parents VALUES(1.00)")
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")

    for type <- [nil, :json], branch <- [:insert, :update, :upsert_insert, :upsert_conflict] do
      reset!(c, branch)
      cmd = command(branch, Decimal.new("1.001"), type, false)
      assert {:ok, statement} = WriteCompiler.compile(cmd, [])
      assert_exact_guard(statement, Decimal.new("1.001"))

      assert {:error, %Error{type: :cardinality_mismatch}} =
               Adapter.execute_write_unsafe(c, cmd, [])

      assert rows(c) == if(branch in [:update, :upsert_conflict], do: [[1, "0.0000"]], else: [])
    end

    sql!(c, "DELETE FROM d")
    first = command(:insert, Decimal.new("1.00"), nil, false)
    invalid = command(:insert, Decimal.new("1.5"), :integer, false)

    invalid = %{
      invalid
      | assignments: [%{field: :id, value: 2}, %{field: :v, value: Decimal.new("1.5")}]
    }

    assert {:error, %Error{type: :invalid_value}} =
             Adapter.execute_write_unsafe(c, %Batch{commands: [first, invalid]}, [])

    assert rows(c) == []
  end

  # The guard compares the original Decimal parameter: as DuckDB's text of
  # it against a VARCHAR key, as its exact double against a DOUBLE/FLOAT key
  # (or not at all when it is not one), and as the exact DECIMAL otherwise.
  # Never through the field's declared-type assignment cast.
  defp assert_exact_guard(statement, value) do
    assert [assignment, guard] = Enum.filter(statement.params, &is_struct(&1, Decimal))
    assert assignment == value and guard == value

    index =
      statement.params
      |> Enum.with_index(1)
      |> Enum.filter(fn {param, _index} -> is_struct(param, Decimal) end)
      |> List.last()
      |> elem(1)

    x = IO.iodata_to_binary(Adapter.parameter_placeholder(index, value))
    [_, guard_sql] = String.split(statement.text, "EXISTS")

    column =
      if guard_sql =~ ~s("selecto_fk_parent"), do: ~s("selecto_fk_parent"."v"), else: ~s("v")

    assert guard_sql =~
             "CASE typeof(#{column}) " <>
               "WHEN 'VARCHAR' THEN CAST(#{column} AS VARCHAR) = CAST(#{x} AS VARCHAR) " <>
               "WHEN 'DOUBLE' THEN #{double_branch(column, x, value)} " <>
               "WHEN 'FLOAT' THEN #{double_branch(column, x, value)} " <>
               "ELSE #{column} = #{x} END"

    for type <- ["INTEGER", "BIGINT", "DOUBLE", "BOOLEAN", "VARCHAR"] do
      refute guard_sql =~ "(SELECT CAST(#{x} AS #{type}))"
    end
  end

  defp double_branch(column, x, value) do
    {n, d} = Decimal.to_float(value) |> Float.ratio()

    if Decimal.equal?(Decimal.div(Decimal.new(n), Decimal.new(d)), value),
      do: "#{column} = CAST(CAST(#{x} AS VARCHAR) AS DOUBLE)",
      else: "false"
  end

  defp command(branch, value, type, tenant?) do
    op = if branch in [:upsert_insert, :upsert_conflict], do: :upsert, else: branch
    guard = %{field: :v, relation: :parents, target_field: :v}

    guard =
      if tenant?, do: Map.merge(guard, %{tenant_field: :tenant_id, tenant_value: 42}), else: guard

    metadata = %{foreign_key_guards: [guard], conflict_target: [:id], upsert_update_fields: [:v]}
    metadata = if type, do: Map.put(metadata, :field_types, %{v: type}), else: metadata

    %Command{
      operation: op,
      relation: :d,
      assignments:
        if(op == :update,
          do: [%{field: :v, value: value}],
          else: [%{field: :id, value: 1}, %{field: :v, value: value}]
        ),
      predicate: {:eq, {:field, :id}, 1},
      metadata: metadata
    }
  end

  defp reset!(c, branch) do
    sql!(c, "DELETE FROM d")
    if branch in [:update, :upsert_conflict], do: sql!(c, "INSERT INTO d VALUES(1,0)")
  end

  defp original_rows(branch, sql_type \\ "INTEGER") do
    value =
      case sql_type do
        "DOUBLE" -> "0.0"
        "BOOLEAN" -> "false"
        _ -> "0"
      end

    if branch in [:update, :upsert_conflict], do: [[1, value]], else: []
  end

  defp rows(c), do: sql!(c, "SELECT id, CAST(v AS VARCHAR) FROM d ORDER BY id")

  defp sql!(c, text) do
    {:ok, result} = Adapter.execute(c, text, [], [])
    result.rows
  end
end
