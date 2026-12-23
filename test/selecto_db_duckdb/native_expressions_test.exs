defmodule SelectoDBDuckDB.NativeExpressionsTest do
  use ExUnit.Case, async: true

  alias Selecto.Expr
  alias SelectoDBDuckDB.Adapter

  setup do
    assert {:ok, conn} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Duckdbex.release(conn) end)

    for sql <- [
          "CREATE TABLE sales (id INTEGER PRIMARY KEY, total INTEGER, placed_at TIMESTAMP, due_on DATE, doc JSON)",
          """
          INSERT INTO sales VALUES
            (1, 10, '2026-03-08 06:30:15', '2026-03-08', '{"a":{"b":null},"tags":["x","y"],"p/q":1}'),
            (2, 25, '2026-05-31 23:59:59', '2026-05-31', '{"a":{"b":5}}'),
            (3, 40, '2026-12-28 00:00:00', '2026-12-28', '{"a":7}'),
            (4, NULL, NULL, NULL, NULL)
          """
        ],
        do: assert({:ok, _} = Adapter.execute(conn, sql, [], []))

    %{conn: conn, sales: Selecto.configure!(domain(), conn, adapter: Adapter)}
  end

  defp rows(query) do
    assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
    rows
  end

  test "date_trunc agrees with DuckDB's at every unit, as a timestamp", context do
    for unit <- ~w(second minute hour day week month quarter year)a,
        field <- ~w(placed_at due_on) do
      query =
        context.sales
        |> Selecto.select([Expr.date_trunc(unit, field)])
        |> Selecto.order_by(["id"])

      assert {:ok, %{rows: expected}} =
               Adapter.execute(
                 context.conn,
                 "SELECT date_trunc('#{unit}', #{field}::TIMESTAMP)::TIMESTAMP FROM sales ORDER BY id",
                 [],
                 []
               )

      assert rows(query) == expected
    end
  end

  test "date_trunc groups, orders and filters, and refuses a zone", context do
    quarter = Expr.date_trunc(:quarter, "placed_at")

    query =
      context.sales
      |> Selecto.select([Expr.sum("total")])
      |> Selecto.filter(Expr.gte(quarter, ~N[2026-04-01 00:00:00]))
      |> Selecto.group_by([quarter])
      |> Selecto.order_by([Expr.desc(quarter)])

    assert rows(query) == [[{0, 40}], [{0, 25}]]

    instants =
      domain()
      |> put_in([:source, :columns, :placed_at, :type], :utc_datetime)
      |> Selecto.configure!(context.conn, adapter: Adapter)

    zoned = Selecto.select(instants, [Expr.date_trunc(:day, "placed_at", timezone: "Asia/Tokyo")])
    assert {:error, %Selecto.Error{}} = Selecto.execute(zoned)
  end

  test "a literal keeps its type in computed values", context do
    text = {:literal, "00701"}

    expressions = [
      Expr.cast(text, :string),
      Expr.cast(Expr.coalesce([Expr.nullif(text, text), text]), :string),
      Expr.cast(Expr.nullif(text, {:literal, "701"}), :string),
      Expr.cast(text, :integer),
      Expr.cast(Expr.nullif({:literal, Decimal.new("1.50")}, {:literal, 2.5}), :decimal),
      Expr.cast({:literal, "2026-03-08"}, :date)
    ]

    query = context.sales |> Selecto.select(expressions) |> Selecto.filter({"id", 1})

    assert [["00701", "00701", "00701", 701, decimal, date]] = rows(query)
    assert Decimal.equal?(decimal, "1.5")
    assert date == ~D[2026-03-08]
  end

  test "a JSON path exists through keys and indexes; other JSON operations refuse", context do
    base = context.sales |> Selecto.select(["id"]) |> Selecto.order_by(["id"])

    for {path, ids} <- [
          {"$.a.b", [[1], [2]]},
          {"$.a", [[1], [2], [3]]},
          {"$.tags[1]", [[1]]},
          {"$.p/q", [[1]]}
        ] do
      filter = Expr.json_path_exists("doc", path)
      assert rows(Selecto.filter(base, filter)) == ids
      assert rows(Selecto.json_filter(base, filter)) == ids
    end

    # A path names one place, and one that does not is refused, not false.
    for path <- ["$[*]", "$.tags[*]", "$.a.*", "$[-1]", "$.tags[-1]"],
        filter = Expr.json_path_exists("doc", path),
        filter <- [filter, Expr.not(filter)] do
      assert_raise ArgumentError, ~r/invalid JSON path segment: "(\*|-1)"/, fn ->
        base |> Selecto.filter(filter) |> Selecto.to_sql()
      end
    end

    contains = Selecto.json_filter(base, {:json_contains, "doc", %{"a" => 7}})
    assert {:error, %Selecto.Error{}} = Selecto.execute(contains)
  end

  test "a number in a JSON path is an index or a key, whichever the value has", context do
    documents = [
      ~s({"a":5}),
      ~s({"a":"x"}),
      ~s({"a":true}),
      ~s({"a":null}),
      ~s({}),
      ~s({"a":{"b":1}}),
      ~s({"a":{"0":7,"1":[4]}}),
      ~s({"a":[9,[3,{"0":"x"}]]}),
      ~s({"a":[null]}),
      ~s([6,[7]])
    ]

    {:ok, _} = Adapter.execute(context.conn, "CREATE TABLE documents (id INT, doc JSON)", [], [])

    for {document, id} <- Enum.with_index(documents, 1),
        do:
          {:ok, _} =
            Adapter.execute(
              context.conn,
              "INSERT INTO documents VALUES (#{id}, '#{document}')",
              [],
              []
            )

    base =
      domain()
      |> put_in([:source, :source_table], "documents")
      |> put_in([:source, :fields], [:id, :doc])
      |> Selecto.configure!(context.conn, adapter: Adapter)

    for {path, ids} <- [
          {["a", 0], [7, 8, 9]},
          {["a", 1, 0], [7, 8]},
          {["a", 1, 1, 0], [8]},
          {["a", 2], []},
          {["a", "01", 0], [8]},
          {[0], [10]},
          {[1, 0], [10]}
        ],
        dotted <- dotted(path) do
      query = base |> Selecto.select(["id"]) |> Selecto.order_by(["id"])

      exists = Selecto.filter(query, Expr.json_path_exists("doc", dotted))
      assert Enum.map(rows(exists), &hd/1) == ids
    end
  end

  test "a decimal can be selected as a literal", context do
    for literal <- [Decimal.new("1.50"), Expr.lit(Decimal.new("1.50"))] do
      query = context.sales |> Selecto.select([literal]) |> Selecto.filter({"id", 1})
      assert [[value]] = rows(query)
      assert Decimal.equal?(value, "1.5")
    end
  end

  defp dotted(path) do
    ["$." <> Enum.join(path, "."), "$" <> Enum.map_join(path, &step/1)]
  end

  defp step(key) when is_binary(key), do: "." <> key
  defp step(index), do: "[#{index}]"

  defp domain do
    %{
      name: "Sales",
      source: %{
        source_table: "sales",
        primary_key: :id,
        fields: [:id, :total, :placed_at, :due_on, :doc],
        redact_fields: [],
        columns: %{
          id: %{type: :integer},
          total: %{type: :integer},
          placed_at: %{type: :naive_datetime},
          due_on: %{type: :date},
          doc: %{type: :json}
        },
        associations: %{}
      },
      schemas: %{},
      joins: %{}
    }
  end
end
