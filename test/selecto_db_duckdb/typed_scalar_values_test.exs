defmodule SelectoDBDuckDB.TypedScalarValuesTest do
  @moduledoc """
  A value that is none of its column's type is refused before a statement, and a map or
  list of a JSON column is stored as JSON.
  """
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.Adapter

  @columns [
    count: {:integer, "INTEGER"},
    big: {:bigint, "BIGINT"},
    ratio: {:float, "DOUBLE"},
    amount: {:decimal, "DECIMAL(12, 2)"},
    active: {:boolean, "BOOLEAN"},
    key: {:uuid, "UUID"},
    note: {:string, "VARCHAR"},
    day: {:date, "DATE"},
    starts: {:time, "TIME"},
    seen: {:utc_datetime, "TIMESTAMPTZ"},
    made: {:naive_datetime, "TIMESTAMP"},
    doc: {:json, "JSON"},
    data: {:map, "VARCHAR"},
    tags: {{:array, :string}, "VARCHAR[]"},
    sizes: {{:array, :integer}, "INTEGER[]"}
  ]

  @today ~D[2026-01-12]
  @noon ~U[2026-01-12 12:00:00Z]
  @uuid "6f1c1c1e-1111-4111-8111-111111111111"

  @invalid [
    count: ["x", "", "12", 1.5, Decimal.new("1.5"), 3_000_000_000, true, :one, @today, ["x"]],
    big: ["x", Decimal.new("1.5"), Decimal.new("1e40"), 9_223_372_036_854_775_808],
    ratio: ["x", "1.5", true, :one, @today],
    amount: ["x", "", true, :one, @today],
    active: ["x", "true", 0, 1, 2, Decimal.new(3), :yes, @today],
    key: ["x", 1, 1.5, true, :one, @today],
    note: [12, 1.5, true, :one, <<255>>],
    day: ["2026-02-30", "x", 1, @noon, ~T[10:00:00]],
    starts: ["25:00:00", "2026-01-12", 1, @noon, @today],
    seen: ["x", 1, true, ~T[10:00:00], <<255>>],
    made: ["x", 1, true, ~T[10:00:00]],
    doc: [{1, 2}, %{"a" => {1, 2}}, <<255>>],
    data: [<<255>>],
    tags: ["x", 1, true, [<<255>>]],
    sizes: [["x"]]
  ]

  @valid [
    count: [{1, 1}, {Decimal.new(3), 3}],
    big: [{3_000_000_000, 3_000_000_000}],
    ratio: [{1, 1.0}, {1.5, 1.5}, {Decimal.new("2.5"), 2.5}],
    amount: [{1, Decimal.new("1.00")}, {"1.5", Decimal.new("1.50")}],
    active: [{true, true}, {false, false}, {nil, nil}],
    key: [{@uuid, @uuid}, {String.upcase(@uuid), @uuid}],
    note: [{"x", "x"}, {"", ""}, {@today, "2026-01-12"}],
    day: [{@today, @today}, {"2026-01-12", @today}],
    starts: [{~T[10:00:00], ~T[10:00:00.000000]}, {"10:00:00", ~T[10:00:00.000000]}],
    seen: [{@noon, ~U[2026-01-12 12:00:00.000000Z]}],
    made: [{~N[2026-01-12 12:00:00], ~N[2026-01-12 12:00:00.000000]}],
    doc: [
      {%{"a" => [1, nil]}, ~s({"a":[1,null]})},
      {["x"], ~s(["x"])},
      {"x", ~s("x")},
      {12, "12"},
      {true, "true"},
      {nil, nil}
    ],
    data: [{%{"a" => 1}, ~s({"a":1})}],
    tags: [{["x"], ["x"]}],
    sizes: [{[1, 2], [1, 2]}]
  ]

  setup do
    {:ok, connection} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(connection) end)

    columns = Enum.map_join(@columns, ", ", fn {name, {_type, sql}} -> "#{name} #{sql}" end)

    {:ok, _} =
      Adapter.execute(
        connection,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, #{columns})",
        [],
        []
      )

    %{engine: Selecto.configure!(domain(), connection, adapter: Adapter), connection: connection}
  end

  test "a value of another type is refused", context do
    for {field, values} <- @invalid, value <- values, write <- [:insert, :update, :upsert] do
      assert {field, value, write, {:error, %{type: :invalid_value}}} =
               {field, value, write, write(context, write, field, value)}

      assert stored(context, field) in [[], [[nil]]]
    end
  end

  test "a value of the type is stored", context do
    for {field, values} <- @valid,
        {value, stored} <- values,
        write <- [:insert, :update, :upsert] do
      assert {field, value, write, {:ok, _result}} =
               {field, value, write, write(context, write, field, value)}

      assert {field, value, stored(context, field)} == {field, value, [[stored]]}
    end
  end

  test "a value from the write's context is checked as well", %{connection: connection} do
    {:ok, command} =
      Selecto.Write.Command.new(%{
        operation: :insert,
        relation: "items",
        assignments: [
          %{field: "id", value: {:literal, 7}},
          %{field: "count", value: {:context, :count}}
        ],
        metadata: %{field_types: %{id: :integer, count: :integer}}
      })

    assert {:error, %{type: :invalid_value}} =
             Adapter.execute_write_unsafe(connection, command, context: %{count: 1.5})

    assert {:error, %{type: :missing_context}} =
             Adapter.execute_write_unsafe(connection, command, context: %{})

    assert {:ok, _} = Adapter.execute_write_unsafe(connection, command, context: %{count: 2})
    assert stored(%{connection: connection}, :count) == [[2]]
  end

  test "a time can be a parameter of a read", %{connection: connection} do
    assert {:ok, %{rows: [[true, false]]}} =
             Adapter.execute(
               connection,
               "SELECT TIME '10:00:00' = $1, TIME '10:00:00' < $1",
               [~T[10:00:00]],
               []
             )
  end

  test "text that is not UTF-8 is refused in any statement", %{connection: connection} do
    for param <- [<<255>>, ["x", <<255>>]] do
      assert {:error, "Invalid Input Error" <> _} =
               Adapter.execute(connection, "SELECT $1", [param], [])

      assert {:error, "Invalid Input Error" <> _} =
               Adapter.stream(connection, "SELECT $1", [param], [])
    end
  end

  defp stored(%{connection: connection}, field) do
    {:ok, %{rows: rows}} =
      Adapter.execute(connection, "SELECT #{field} FROM items WHERE id = 7", [], [])

    rows
  end

  defp write(%{engine: engine, connection: connection}, write, field, value) do
    {:ok, _} = Adapter.execute(connection, "DELETE FROM items", [], [])

    if write != :insert,
      do: {:ok, _} = Adapter.execute(connection, "INSERT INTO items (id) VALUES (7)", [], [])

    values = %{to_string(field) => value}
    row = Map.put(values, "id", 7)
    new = Selecto.write(engine)

    case write do
      :insert -> SelectoUpdato.insert(new, row)
      :update -> new |> SelectoUpdato.update(values) |> SelectoUpdato.filter({"id", 7})
      :upsert -> new |> SelectoUpdato.upsert(row) |> SelectoUpdato.conflict_target(["id"])
    end
    |> SelectoUpdato.execute(engine)
  end

  defp domain do
    columns = Map.new(@columns, fn {name, {type, _sql}} -> {name, %{type: type}} end)
    columns = Map.put(columns, :id, %{type: :integer})

    %{
      name: "Items",
      source: %{
        source_table: "items",
        primary_key: :id,
        fields: Map.keys(columns),
        redact_fields: [],
        columns: columns,
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          insert: %{enabled: true},
          update: %{enabled: true},
          upsert: %{enabled: true, conflict_targets: [["id"]]}
        },
        fields:
          Map.new(columns, fn {name, _column} ->
            {name, %{insertable: true, updatable: name != :id}}
          end)
      }
    }
  end
end
