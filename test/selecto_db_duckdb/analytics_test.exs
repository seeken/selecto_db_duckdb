defmodule SelectoDBDuckDB.AnalyticsTest do
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.Adapter
  alias SelectoDBDuckDB.Analytics, as: A

  setup do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)

    for sql <- [
          "CREATE TABLE sales (id INTEGER, region VARCHAR, amount DECIMAL(12,2))",
          "INSERT INTO sales VALUES (1, 'east', 99999999.99), (2, 'east', 21474836.48), " <>
            "(3, 'west', -99999999.99), (4, 'west', 42949672.96), (5, 'west', 42949672.96), " <>
            "(6, 'north', 0.01)",
          "CREATE TABLE trades (id INTEGER, symbol VARCHAR, ts TIMESTAMP)",
          "INSERT INTO trades VALUES (1, 'A', TIMESTAMP '2026-01-01 10:00:05'), " <>
            "(2, 'A', TIMESTAMP '2026-01-01 10:00:30'), (3, 'B', TIMESTAMP '2026-01-01 10:00:01'), " <>
            "(4, 'B', TIMESTAMP '2026-01-01 09:00:00')",
          "CREATE TABLE quotes (symbol VARCHAR, ts TIMESTAMP, price DECIMAL(16,4))",
          "INSERT INTO quotes VALUES ('A', TIMESTAMP '2026-01-01 10:00:00', 999999999999.9999), " <>
            "('A', TIMESTAMP '2026-01-01 10:00:20', 214748.3648), " <>
            "('B', TIMESTAMP '2026-01-01 10:00:00', -999999999999.9999)",
          "CREATE TABLE big AS SELECT i AS id, CAST(i * 10000.01 AS DECIMAL(15,2)) AS v FROM range(5000) t(i)"
        ] do
      assert {:ok, _} = Adapter.execute(c, sql, [], [])
    end

    %{c: c}
  end

  defp rows!(c, sql, params \\ []) do
    assert {:ok, %{rows: rows}} = Adapter.execute(c, sql, params, [])
    rows
  end

  defp d(text), do: Decimal.new(text)

  test "fragments are quoted and rendered by the module" do
    assert A.qualify_top_n(partition_by: ["region"], order_by: [{"amount", :desc}, "id"], n: 2) ==
             ~s|QUALIFY row_number() OVER (PARTITION BY "region" ORDER BY "amount" DESC, "id") <= 2|

    assert A.qualify(:count, :>, 1, partition_by: [{"s", "region"}]) ==
             ~s|QUALIFY count(*) OVER (PARTITION BY "s"."region") > 1|

    assert A.asof_join({"main", "quotes"}, "q",
             by: [{{"t", "symbol"}, {"q", "symbol"}}],
             match: {{"t", "ts"}, :>=, {"q", "ts"}},
             type: :left
           ) ==
             ~s|ASOF LEFT JOIN "main"."quotes" AS "q" ON "t"."symbol" = "q"."symbol" AND "t"."ts" >= "q"."ts"|

    assert A.sample(:bernoulli, {12.5, :percent}, seed: 42) ==
             "USING SAMPLE bernoulli(12.5 PERCENT) REPEATABLE (42)"

    assert A.sample(:reservoir, {10, :rows}) == "USING SAMPLE reservoir(10 ROWS)"
    assert A.approx_quantile("amount", 0.5) == ~s|approx_quantile("amount", 0.5)|

    assert A.approx_quantile({"s", "amount"}, [0, Decimal.new("0.25"), 1.0]) ==
             ~s|approx_quantile("s"."amount", [0, 0.25, 1.0])|

    assert A.histogram(~s|we"ird|) == ~s|histogram("we""ird")|
    assert A.as(A.histogram("region"), "h") == ~s|histogram("region") AS "h"|
  end

  test "invalid arguments raise ArgumentError" do
    assert_raise ArgumentError, fn -> apply(A, :qualify_top_n, [[partition_by: ["region"]]]) end
    assert_raise ArgumentError, fn -> apply(A, :qualify_top_n, [[order_by: ["id"], n: 0]]) end

    assert_raise ArgumentError, fn ->
      apply(A, :qualify_top_n, [[order_by: [{"id", :sideways}]]])
    end

    assert_raise ArgumentError, fn ->
      apply(A, :qualify_top_n, [[order_by: ["id"], function: :ntile]])
    end

    assert_raise ArgumentError, fn -> apply(A, :qualify, [:sum, :<=, 1]) end
    assert_raise ArgumentError, fn -> apply(A, :qualify, [:rank, :like, 1]) end
    assert_raise ArgumentError, fn -> apply(A, :qualify, [:rank, :<=, "1; DROP TABLE x"]) end

    assert_raise ArgumentError, fn ->
      apply(A, :asof_join, ["q", "q", [match: {"a", :=, "b"}]])
    end

    assert_raise ArgumentError, fn ->
      A.asof_join("q", "q", match: {"a", :>=, "b"}, type: :right)
    end

    assert_raise ArgumentError, fn -> apply(A, :sample, [:bernoulli, {101, :percent}]) end
    assert_raise ArgumentError, fn -> apply(A, :sample, [:bernoulli, {10, :rows}]) end

    assert_raise ArgumentError, fn ->
      apply(A, :sample, [:bernoulli, {10, :percent}, [seed: -1]])
    end

    assert_raise ArgumentError, fn -> apply(A, :sample, [:random, {10, :percent}]) end
    assert_raise ArgumentError, fn -> apply(A, :approx_quantile, ["amount", 1.5]) end
    assert_raise ArgumentError, fn -> apply(A, :approx_quantile, ["amount", []]) end
    assert_raise ArgumentError, fn -> apply(A, :histogram, [""]) end
    assert_raise ArgumentError, fn -> apply(A, :histogram, [nil]) end
  end

  test "QUALIFY keeps the top rows of each partition with exact decimals", %{c: c} do
    sql =
      "SELECT region, id, amount FROM sales " <>
        A.qualify_top_n(partition_by: ["region"], order_by: [{"amount", :desc}, "id"]) <>
        " ORDER BY region"

    assert rows!(c, sql) == [
             ["east", 1, d("99999999.99")],
             ["north", 6, d("0.01")],
             ["west", 4, d("42949672.96")]
           ]

    ties =
      "SELECT id FROM sales " <>
        A.qualify_top_n(
          partition_by: ["region"],
          order_by: [{"amount", :desc}],
          function: :rank
        ) <> " AND region = 'west' ORDER BY id"

    assert rows!(c, ties) == [[4], [5]]

    crowded =
      "SELECT DISTINCT region FROM sales " <>
        A.qualify(:count, :>, 1, partition_by: ["region"]) <> " ORDER BY region"

    assert rows!(c, crowded) == [["east"], ["west"]]
  end

  test "ASOF JOIN matches the latest earlier quote with exact prices", %{c: c} do
    inner =
      "SELECT t.id, q.price FROM trades AS t " <>
        A.asof_join("quotes", "q",
          by: [{{"t", "symbol"}, {"q", "symbol"}}],
          match: {{"t", "ts"}, :>=, {"q", "ts"}}
        ) <> " ORDER BY t.id"

    assert rows!(c, inner) == [
             [1, d("999999999999.9999")],
             [2, d("214748.3648")],
             [3, d("-999999999999.9999")]
           ]

    left =
      "SELECT t.id, q.price FROM trades AS t " <>
        A.asof_join("quotes", "q",
          by: [{{"t", "symbol"}, {"q", "symbol"}}],
          match: {{"t", "ts"}, :>=, {"q", "ts"}},
          type: :left
        ) <> " ORDER BY t.id"

    assert List.last(rows!(c, left)) == [4, nil]
  end

  test "USING SAMPLE ... REPEATABLE returns the same rows on every run", %{c: c} do
    sql =
      "SELECT id, v FROM big " <> A.sample(:bernoulli, {10, :percent}, seed: 7) <> " ORDER BY id"

    first = rows!(c, sql)

    assert first == rows!(c, sql)
    assert length(first) in 300..700
    assert Enum.all?(first, fn [id, v] -> v == Decimal.mult(id, d("10000.01")) end)

    reservoir = "SELECT count(*) FROM big " <> A.sample(:reservoir, {25, :rows}, seed: 3)
    assert rows!(c, reservoir) == [[25]]

    system = "SELECT id FROM big " <> A.sample(:system, {50, :percent}, seed: 1) <> " ORDER BY id"
    assert rows!(c, system) == rows!(c, system)
  end

  test "approx_quantile and histogram over DECIMAL(12,2) are exact", %{c: c} do
    # A scalar approx_quantile of a DECIMAL is DuckDB's approximate BIGINT; the
    # list form keeps the DECIMAL type and reads exactly.
    assert [[median, [low, high]]] =
             rows!(
               c,
               "SELECT " <>
                 A.approx_quantile("amount", 0.5) <>
                 ", " <> A.approx_quantile("amount", [0.0, 1.0]) <> " FROM sales"
             )

    assert is_integer(median)
    assert low == d("-99999999.99")
    assert high == d("99999999.99")

    assert rows!(c, "SELECT " <> A.histogram("amount") <> " FROM sales") == [
             [
               [
                 {d("-99999999.99"), 1},
                 {d("0.01"), 1},
                 {d("21474836.48"), 1},
                 {d("42949672.96"), 2},
                 {d("99999999.99"), 1}
               ]
             ]
           ]

    assert rows!(c, "SELECT region, " <> A.histogram("id") <> " FROM sales GROUP BY 1 ORDER BY 1") ==
             [["east", [{1, 1}, {2, 1}]], ["north", [{6, 1}]], ["west", [{3, 1}, {4, 1}, {5, 1}]]]
  end

  test "analytical fragments stream with exact decimals", %{c: c} do
    sql =
      "SELECT id, v FROM big " <>
        A.qualify_top_n(order_by: [{"v", :desc}], n: 3000) <> " ORDER BY id"

    assert {:ok, stream, ["id", "v"]} = Adapter.stream(c, sql, [], [])
    rows = Enum.to_list(stream)

    assert length(rows) == 3000
    assert hd(rows) == [2000, d("20000020.00")]
    assert List.last(rows) == [4999, d("49990049.99")]
  end
end
