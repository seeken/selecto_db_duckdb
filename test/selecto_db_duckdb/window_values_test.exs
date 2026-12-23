defmodule SelectoDBDuckDB.WindowValuesTest do
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.Adapter

  setup_all do
    {:ok, connection} = Adapter.connect(database: ":memory:")

    for sql <- [
          "CREATE TABLE sales (id INTEGER PRIMARY KEY, kind VARCHAR(10), total DECIMAL(10,0))",
          "INSERT INTO sales VALUES (1, 'web', 10), (2, 'web', 25), (3, 'shop', 40), " <>
            "(4, 'shop', NULL)"
        ],
        do: {:ok, _result} = Adapter.execute(connection, sql, [], [])

    %{connection: connection}
  end

  test "lag and lead with a default, in an order of a computed column", %{connection: connection} do
    # Each constant is a parameter of its own, bound where it stands in the statement.
    computed = %{
      "total_or_30" => %{select: {:coalesce, ["total", {:literal, 30}]}, type: :decimal},
      "kind_no" => %{
        select: {:case, [{[{"kind", "shop"}], {:literal, 1}}], {:literal, 2}},
        type: :integer
      },
      "number" => %{
        select: {:case, [{[{"kind", "web"}], "id"}], {:literal, 100}},
        type: :integer
      }
    }

    sales =
      sales_domain()
      |> Map.put(:custom_columns, computed)
      |> Selecto.configure!(connection, adapter: Adapter)
      |> Selecto.select(["id"])
      |> Selecto.order_by(["id"])

    by_total = [order_by: [{"total_or_30", :desc}]]

    for {function, arguments, over, expected} <- [
          {:lag, ["id", 1, -7], by_total, [2, 4, -7, 3]},
          {:lag, ["number", 1, -5], [partition_by: ["kind_no"]] ++ by_total, [2, -5, -5, 100]},
          {:lag, ["id", 2, -7], [order_by: ["id"]], [-7, -7, 1, 2]},
          # The default is for a missing row, not for the NULL of row 4.
          {:lead, ["total", 1, 0], [order_by: ["id"]], [25, 40, nil, 0]},
          {:lead, ["total", 1], [order_by: ["id"]], [25, 40, nil, nil]},
          {:lead, ["total", 1, nil], [order_by: ["id"]], [25, 40, nil, nil]}
        ] do
      query = Selecto.window_function(sales, function, arguments, over: over, as: "w")
      assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)

      values =
        Enum.map(rows, fn
          [_id, %Decimal{} = value] -> Decimal.to_integer(value)
          [_id, value] -> value
        end)

      assert {function, arguments, values} == {function, arguments, expected}
    end
  end

  defp sales_domain do
    %{
      name: "Sales",
      source: %{
        source_table: "sales",
        primary_key: :id,
        fields: [:id, :kind, :total],
        redact_fields: [],
        columns: %{id: %{type: :integer}, kind: %{type: :string}, total: %{type: :decimal}},
        associations: %{}
      },
      schemas: %{},
      joins: %{}
    }
  end
end
