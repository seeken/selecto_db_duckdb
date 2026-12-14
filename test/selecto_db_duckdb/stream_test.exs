defmodule SelectoDBDuckDB.StreamTest do
  use ExUnit.Case, async: false

  alias SelectoDBDuckDB.Adapter

  @rows 10_000

  setup do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)

    {:ok, _} =
      Adapter.execute(
        c,
        "CREATE TABLE ledger AS SELECT i AS id, CAST(i % 3 AS VARCHAR) AS g, " <>
          "CAST(9999999999999999.99 - i * 1000000000.01 AS DECIMAL(18,2)) AS amount, " <>
          "CAST(99999999.99 - i AS DECIMAL(12,2)) AS small " <>
          "FROM range(#{@rows}) t(i)",
        [],
        []
      )

    %{c: c}
  end

  defp expected_amount(i),
    do:
      Decimal.sub(
        Decimal.new("9999999999999999.99"),
        Decimal.mult(i, Decimal.new("1000000000.01"))
      )

  test "streams every row over several DuckDB chunks with exact decimals", %{c: c} do
    assert {:ok, stream, ["id", "amount", "small"]} =
             Adapter.stream(c, "SELECT id, amount, small FROM ledger ORDER BY id", [], [])

    rows = Enum.to_list(stream)
    assert length(rows) == @rows

    for [id, amount, small] <- rows do
      assert amount == expected_amount(id)
      assert small == Decimal.sub(Decimal.new("99999999.99"), id)
    end

    assert {:ok, %{rows: ^rows}} =
             Adapter.execute(c, "SELECT id, amount, small FROM ledger ORDER BY id", [], [])
  end

  test "a stream binds parameters, can be enumerated again and halts early", %{c: c} do
    assert {:ok, stream, ["g", "total"]} =
             Adapter.stream(
               c,
               "SELECT g, sum(amount) AS total FROM ledger WHERE id >= $1 GROUP BY g ORDER BY g",
               [0],
               []
             )

    first = Enum.to_list(stream)
    assert first == Enum.to_list(stream)
    assert [["0", %Decimal{}], ["1", %Decimal{}], ["2", %Decimal{}]] = first

    assert {:ok, stream, _columns} =
             Adapter.stream(c, "SELECT id, small FROM ledger ORDER BY id", [], [])

    assert Enum.take(stream, 3) == [
             [0, Decimal.new("99999999.99")],
             [1, Decimal.new("99999998.99")],
             [2, Decimal.new("99999997.99")]
           ]

    # The halted stream released its result; the connection still reads.
    assert {:ok, %{rows: [[@rows]]}} = Adapter.execute(c, "SELECT count(*) FROM ledger", [], [])
  end

  test "a query DuckDB cannot bind is refused before a stream exists", %{c: c} do
    assert {:error, "Catalog Error" <> _} = Adapter.stream(c, "SELECT * FROM nope", [], [])

    assert {:error, %Selecto.Error{type: :validation_error}} =
             Adapter.stream(c, "DELETE FROM ledger", [], [])

    assert {:ok, %{rows: [[@rows]]}} = Adapter.execute(c, "SELECT count(*) FROM ledger", [], [])
    assert {:error, {:invalid_connection, :nope}} = Adapter.stream(:nope, "SELECT 1", [], [])
  end

  test "a failure while the stream runs raises a sanitized Selecto.Error", %{c: c} do
    assert {:ok, stream, ["v"]} =
             Adapter.stream(
               c,
               "SELECT CAST(g || 'x' AS INTEGER) AS v FROM ledger",
               [],
               []
             )

    error = assert_raise Selecto.Error, fn -> Enum.to_list(stream) end
    refute error.message =~ "0x"
  end

  describe "through Selecto" do
    defp domain do
      %{
        name: "Ledger",
        source: %{
          source_table: "ledger",
          primary_key: :id,
          fields: [:id, :g, :amount, :small],
          redact_fields: [],
          columns: %{
            id: %{type: :integer},
            g: %{type: :string},
            amount: %{type: :decimal},
            small: %{type: :decimal}
          },
          associations: %{}
        },
        schemas: %{},
        joins: %{}
      }
    end

    test "execute and execute_stream return exact decimals", %{c: c} do
      selecto =
        domain()
        |> Selecto.configure!(c, adapter: Adapter)
        |> Selecto.select(["id", "amount", "small"])
        |> Selecto.filter({"id", {:lt, 5}})
        |> Selecto.order_by(["id"])

      assert {:ok, {rows, _columns, _aliases}} =
               Selecto.execute(selecto, analyze_complexity: false)

      assert rows ==
               for(
                 i <- 0..4,
                 do: [i, expected_amount(i), Decimal.sub(Decimal.new("99999999.99"), i)]
               )

      assert {:ok, stream} = Selecto.execute_stream(selecto, analyze_complexity: false)
      assert Enum.map(stream, fn {row, _columns, _aliases} -> row end) == rows
    end

    test "aggregates and Decimal filters are exact", %{c: c} do
      selecto =
        domain()
        |> Selecto.configure!(c, adapter: Adapter)
        |> Selecto.select([
          Selecto.Expr.as({:max, "amount"}, "top"),
          Selecto.Expr.as({:min, "small"}, "low"),
          Selecto.Expr.as(Selecto.Expr.count(), "n")
        ])
        |> Selecto.filter({"small", {:gte, Decimal.new("99999990.99")}})

      assert {:ok, {[[top, low, n]], _columns, _aliases}} =
               Selecto.execute(selecto, analyze_complexity: false)

      assert top == Decimal.new("9999999999999999.99")
      assert low == Decimal.new("99999990.99")
      assert n == 10
    end
  end
end
