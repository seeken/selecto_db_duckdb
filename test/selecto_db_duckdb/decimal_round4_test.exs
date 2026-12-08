defmodule SelectoDBDuckDB.DecimalRound4Test do
  use ExUnit.Case, async: false

  alias Selecto.Write.{Command, Error}
  alias SelectoDBDuckDB.{Adapter, WriteCompiler}

  test "numeric aliases compile exactly like decimal across scalar forms and branches" do
    values = [
      "1.001",
      1.001,
      1,
      Decimal.new("1.001"),
      {1001, 4, 3},
      {{1001, 0}, 19, 3},
      {1001, 12, 3},
      nil,
      true,
      "1e-39",
      "1" <> String.duplicate("0", 1_000),
      Integer.pow(10, 38)
    ]

    for type <- [:numeric, "numeric"],
        op <- [:insert, :update, :upsert],
        guarded <- [false, true],
        value <- values,
        form <- [value, {:literal, value}, {:context, :v}] do
      command = command(op, form, type, guarded)
      decimal = %{command | metadata: Map.put(command.metadata, :field_types, %{v: :decimal})}

      assert WriteCompiler.compile(command, context: %{v: value}) ==
               WriteCompiler.compile(decimal, context: %{v: value})
    end
  end

  test "numeric guard refuses finer values and preserves state on every write branch" do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)
    sql!(c, "CREATE TABLE parents(v DECIMAL(10,2))")
    sql!(c, "INSERT INTO parents VALUES(1.00)")
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,3))")

    for type <- [:numeric, "numeric"],
        branch <- [:insert, :update, :upsert_insert, :upsert_conflict],
        value <- ["1.001", 1.001, Decimal.new("1.001"), {1001, 4, 3}],
        form <- [value, {:literal, value}, {:context, :v}] do
      sql!(c, "DELETE FROM d")
      existing? = branch in [:update, :upsert_conflict]
      if existing?, do: sql!(c, "INSERT INTO d VALUES(1,2.500)")
      op = if branch in [:upsert_insert, :upsert_conflict], do: :upsert, else: branch
      command = command(op, form, type, true)
      assert {:ok, statement} = WriteCompiler.compile(command, context: %{v: value})
      assert [assignment, guard] = Enum.filter(statement.params, &is_struct(&1, Decimal))
      assert assignment == guard
      assert Decimal.equal?(assignment, Decimal.new("1.001"))

      assert {:error, %Error{type: :cardinality_mismatch}} =
               Adapter.execute_write_unsafe(c, command, context: %{v: value})

      assert sql!(c, "SELECT id, CAST(v AS VARCHAR) FROM d") ==
               if(existing?, do: [[1, "2.500"]], else: [])

      # The exact parent value still succeeds, with the same assignment/guard parameter.
      exact = command(op, "1.00", type, true)
      assert {:ok, _} = Adapter.execute_write_unsafe(c, exact, [])
      assert sql!(c, "SELECT id, CAST(v AS VARCHAR) FROM d") == [[1, "1.000"]]
    end
  end

  test "long decimal text, large integers and extreme exponents refuse promptly" do
    inputs =
      Enum.map([30_000, 100_000, 200_000, 400_000], fn zeros ->
        {"text with #{zeros} trailing zeros", "1" <> String.duplicate("0", zeros)}
      end) ++
        [
          {"long fractional text", "0.5" <> String.duplicate("0", 200_000)},
          {"huge positive integer", Integer.pow(10, 100_000)},
          {"huge negative integer", -Integer.pow(10, 100_000)},
          {"huge positive exponent", "1e999999999"},
          {"huge negative exponent", "1e-999999999"},
          {"bounded text with enormous exponent", "1e-" <> String.duplicate("9", 990)}
        ]

    for {label, value} <- inputs, form <- [value, {:literal, value}, {:context, :v}] do
      {elapsed, result} = :timer.tc(fn -> compile(form, context: %{v: value}) end)
      assert {:error, %Error{type: :invalid_value}} = result
      assert elapsed < 500_000, "#{label} took #{elapsed / 1000} ms"
    end
  end

  test "decimal limits apply after trimming and preserve exact boundary values" do
    for value <- [Integer.pow(10, 38), -Integer.pow(10, 38)] do
      assert {:error, %Error{type: :invalid_value}} = compile(value)
    end

    for value <- [Integer.pow(10, 38) - 1, 1 - Integer.pow(10, 38)] do
      assert {:ok, %{params: [%Decimal{} = decimal]}} = compile(value)
      assert Decimal.equal?(decimal, Decimal.new(value))
    end

    literal = "0.5" <> String.duplicate("0", 997)
    assert byte_size(literal) == 1_000
    assert {:ok, %{params: [decimal]}} = compile("\t\r\n " <> literal <> " \v\f")
    assert Decimal.equal?(decimal, Decimal.new("0.5"))
    assert {:error, %Error{type: :invalid_value}} = compile(literal <> "0")
  end

  defp compile(value, opts \\ []) do
    WriteCompiler.compile(
      %Command{
        operation: :insert,
        relation: :d,
        assignments: [%{field: :v, value: value}],
        metadata: %{field_types: %{v: :decimal}}
      },
      opts
    )
  end

  defp command(op, value, type, guarded) do
    metadata = %{field_types: %{v: type}, conflict_target: [:id], upsert_update_fields: [:v]}

    metadata =
      if guarded,
        do:
          Map.put(metadata, :foreign_key_guards, [
            %{field: :v, relation: :parents, target_field: :v}
          ]),
        else: metadata

    %Command{
      operation: op,
      relation: :d,
      assignments:
        if(op == :update,
          do: [%{field: :v, value: value}],
          else: [
            %{field: :id, value: 1},
            %{field: :v, value: value}
          ]
        ),
      predicate: {:eq, {:field, :id}, 1},
      metadata: metadata
    }
  end

  defp sql!(c, text) do
    {:ok, result} = Adapter.execute(c, text, [], [])
    result.rows
  end
end
