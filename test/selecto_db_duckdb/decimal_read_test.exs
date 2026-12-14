defmodule SelectoDBDuckDB.DecimalReadTest do
  use ExUnit.Case, async: true

  # Duckdbex 0.3.21 keeps only the low 32 bits of a DECIMAL of width 10 to
  # 18. Every read returns every DECIMAL exactly, as a Decimal with the
  # column's scale (README, "DECIMAL widths 10 to 18").

  alias SelectoDBDuckDB.{Adapter, DecimalRead}

  setup do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)

    exec!(c, """
    CREATE TABLE amounts (id INTEGER PRIMARY KEY, g VARCHAR, a DECIMAL(12,2), b DECIMAL(18,2),
                          c DECIMAL(18,4), w DECIMAL(9,2), x DECIMAL(38,10), z DECIMAL(10,4))
    """)

    exec!(c, """
    INSERT INTO amounts VALUES
      (1, 'p', 99999999.99, 9999999999999999.99, 99999999999999.9999, 9999999.99,
       9999999999999999999999999999.9999999999, 0.0000),
      (2, 'p', -99999999.99, -9999999999999999.99, -99999999999999.9999, -9999999.99,
       -9999999999999999999999999999.9999999999, 999999.9999),
      (3, 'q', 21474836.48, 21474836.48, 214748.3648, 0.01, 0, -0.0001),
      (4, 'q', -21474836.49, 42949672.96, 0.0000, NULL, NULL, NULL),
      (5, 'r', NULL, NULL, NULL, NULL, NULL, NULL)
    """)

    %{c: c}
  end

  defp exec!(c, sql, params \\ []) do
    assert {:ok, result} = Adapter.execute(c, sql, params, [])
    result
  end

  defp rows(c, sql, params \\ []), do: exec!(c, sql, params).rows

  defp d(text), do: Decimal.new(text, max_digits: 38)

  test "the driver alone still truncates widths 10 to 18", %{c: c} do
    {:ok, ref} = Duckdbex.query(c, "SELECT a FROM amounts WHERE id = 1", [])
    assert Duckdbex.fetch_all(ref) == [[{1_410_065_407, 12, 2}]]
    Duckdbex.release(ref)
  end

  test "every width 1 to 38 reads its boundary values exactly with their scale", %{c: c} do
    for width <- 1..38, scale <- Enum.uniq([0, min(2, width), div(width, 2), width]) do
      whole = String.duplicate("9", width - scale)
      fraction = String.duplicate("9", scale)

      max =
        if scale == 0, do: whole, else: if(whole == "", do: "0", else: whole) <> "." <> fraction

      zero = if scale == 0, do: "0", else: "0." <> String.duplicate("0", scale)
      one = if scale == width, do: zero, else: "1" <> String.slice(zero, 1..-1//1)
      type = "DECIMAL(#{width},#{scale})"

      sql =
        "SELECT CAST('#{max}' AS #{type}), CAST('-#{max}' AS #{type}), CAST('#{zero}' AS #{type}), " <>
          "CAST('#{one}' AS #{type}), CAST(NULL AS #{type})"

      assert rows(c, sql) == [[d(max), d("-" <> max), d(zero), d(one), nil]], type
    end
  end

  test "values on both sides of the driver's 32-bit limit are exact", %{c: c} do
    assert rows(c, "SELECT id, a, b, c, w, x, z FROM amounts ORDER BY id") == [
             [
               1,
               d("99999999.99"),
               d("9999999999999999.99"),
               d("99999999999999.9999"),
               d("9999999.99"),
               d("9999999999999999999999999999.9999999999"),
               d("0.0000")
             ],
             [
               2,
               d("-99999999.99"),
               d("-9999999999999999.99"),
               d("-99999999999999.9999"),
               d("-9999999.99"),
               d("-9999999999999999999999999999.9999999999"),
               d("999999.9999")
             ],
             [
               3,
               d("21474836.48"),
               d("21474836.48"),
               d("214748.3648"),
               d("0.01"),
               d("0E-10"),
               d("-0.0001")
             ],
             [4, d("-21474836.49"), d("42949672.96"), d("0.0000"), nil, nil, nil],
             [5, nil, nil, nil, nil, nil, nil]
           ]
  end

  test "zeros and trailing zeros keep the column's scale", %{c: c} do
    assert [[c4, z1, w3, x3]] =
             rows(
               c,
               "SELECT (SELECT c FROM amounts WHERE id = 4), (SELECT z FROM amounts WHERE id = 1), " <>
                 "(SELECT w FROM amounts WHERE id = 3), (SELECT x FROM amounts WHERE id = 3)"
             )

    assert Decimal.to_string(c4, :normal) == "0.0000"
    assert Decimal.to_string(z1, :normal) == "0.0000"
    assert Decimal.to_string(w3, :normal) == "0.01"
    assert Decimal.to_string(x3, :normal) == "0.0000000000"
    assert [[b]] = rows(c, "SELECT CAST(5 AS DECIMAL(18,6))")
    assert Decimal.to_string(b, :normal) == "5.000000"
  end

  test "aggregates over widths 10 to 18 are exact", %{c: c} do
    assert rows(c, "SELECT sum(a), min(a), max(a), min(b), max(b), sum(b) FROM amounts") == [
             [
               d("-0.01"),
               d("-99999999.99"),
               d("99999999.99"),
               d("-9999999999999999.99"),
               d("9999999999999999.99"),
               d("64424509.44")
             ]
           ]

    # avg of a DECIMAL is a DOUBLE in DuckDB.
    assert [[avg]] = rows(c, "SELECT avg(a) FROM amounts WHERE id IN (1, 3)")
    assert_in_delta avg, 60_737_418.235, 0.001

    assert rows(c, "SELECT g, sum(a), max(b), count(*) FROM amounts GROUP BY g ORDER BY g") == [
             ["p", d("0.00"), d("9999999999999999.99"), 2],
             ["q", d("-0.01"), d("42949672.96"), 2],
             ["r", nil, nil, 1]
           ]

    assert rows(
             c,
             "SELECT arg_max(a, id), first(b ORDER BY id), list(a ORDER BY id), " <>
               "median(a), quantile_disc(b, 0.5) FROM amounts WHERE id <= 2"
           ) == [
             [
               d("-99999999.99"),
               d("9999999999999999.99"),
               [d("99999999.99"), d("-99999999.99")],
               d("0.00"),
               d("-9999999999999999.99")
             ]
           ]
  end

  test "expressions, casts and CASE over widths 10 to 18 are exact", %{c: c} do
    assert rows(
             c,
             "SELECT a + a, a * 2, -a, abs(a), round(a, 1), CAST(a AS DECIMAL(15,3)), " <>
               "CASE WHEN id = 1 THEN a ELSE b END, COALESCE(NULL, b), a - 0.01 " <>
               "FROM amounts WHERE id = 1"
           ) == [
             [
               d("199999999.98"),
               d("199999999.98"),
               d("-99999999.99"),
               d("99999999.99"),
               d("100000000.0"),
               d("99999999.990"),
               d("99999999.99"),
               d("9999999999999999.99"),
               d("99999999.98")
             ]
           ]
  end

  test "joins, CTEs, subqueries and set operations read exactly", %{c: c} do
    exec!(c, "CREATE TABLE prices (id INTEGER, p DECIMAL(16,2))")
    exec!(c, "INSERT INTO prices VALUES (1, 12345678901234.56), (2, -12345678901234.56)")

    assert rows(
             c,
             "SELECT amounts.id, a, p FROM amounts JOIN prices ON prices.id = amounts.id ORDER BY 1"
           ) == [
             [1, d("99999999.99"), d("12345678901234.56")],
             [2, d("-99999999.99"), d("-12345678901234.56")]
           ]

    assert rows(
             c,
             "SELECT amounts.id, p FROM amounts LEFT JOIN prices USING (id) WHERE amounts.id IN (2, 3) ORDER BY 1"
           ) == [[2, d("-12345678901234.56")], [3, nil]]

    assert rows(
             c,
             "WITH big AS (SELECT id, b FROM amounts WHERE b > 1000) " <>
               "SELECT id, b, (SELECT max(p) FROM prices) FROM big ORDER BY id"
           ) == [
             [1, d("9999999999999999.99"), d("12345678901234.56")],
             [3, d("21474836.48"), d("12345678901234.56")],
             [4, d("42949672.96"), d("12345678901234.56")]
           ]

    assert rows(
             c,
             "SELECT a FROM amounts WHERE id = 1 UNION ALL SELECT p FROM prices WHERE id = 2 " <>
               "EXCEPT SELECT 0 ORDER BY 1"
           ) == [[d("-12345678901234.56")], [d("99999999.99")]]

    assert rows(c, "SELECT * FROM (SELECT b FROM amounts WHERE id = 2) AS s") ==
             [[d("-9999999999999999.99")]]

    assert rows(
             c,
             "SELECT id FROM amounts WHERE a IN (SELECT a FROM amounts WHERE a > 99999999) ORDER BY id"
           ) == [[1]]
  end

  test "statement shapes DuckDB reads: FROM-first, VALUES, TABLE, parentheses, PIVOT", %{c: c} do
    assert rows(c, "FROM amounts SELECT a WHERE id = 1") == [[d("99999999.99")]]
    assert rows(c, "VALUES (CAST(99999999.99 AS DECIMAL(12,2)))") == [[d("99999999.99")]]
    assert [first | _] = rows(c, "TABLE amounts")
    assert Enum.at(first, 2) == d("99999999.99")
    assert rows(c, "(SELECT a FROM amounts WHERE id = 1)") == [[d("99999999.99")]]

    assert rows(
             c,
             "PIVOT amounts ON g IN ('p', 'q') USING max(b) GROUP BY id ORDER BY id LIMIT 2"
           ) ==
             [[1, d("9999999999999999.99"), nil], [2, d("-9999999999999999.99"), nil]]
  end

  test "comments, a trailing semicolon and parameters keep working", %{c: c} do
    assert rows(
             c,
             "-- lead\n/* block /* nested */ */ SELECT a FROM amounts WHERE id = $1; -- tail",
             [1]
           ) ==
             [[d("99999999.99")]]

    assert rows(c, "SELECT a FROM amounts WHERE id = $1 -- no newline", [2]) ==
             [[d("-99999999.99")]]

    assert rows(c, "SELECT ';' AS s, $$;$$ AS t, a FROM amounts WHERE g = $1 AND id = 1", ["p"]) ==
             [[";", ";", d("99999999.99")]]

    assert rows(c, "SELECT a FROM amounts WHERE a = $1", [Decimal.new("99999999.99")]) ==
             [[d("99999999.99")]]
  end

  test "column names, including duplicates and generated names, are kept", %{c: c} do
    assert %{columns: ["a", "a", "sum(b)", "we\"ird", "1"], rows: [[a, a, b, a, 1]]} =
             exec!(
               c,
               ~s|SELECT a, a, sum(b), a AS "we""ird", 1 FROM amounts WHERE id = 1 GROUP BY a|
             )

    assert a == d("99999999.99")
    assert b == d("9999999999999999.99")
  end

  test "nested types holding widths 10 to 18 are exact", %{c: c} do
    exec!(c, """
    CREATE TABLE nested (id INTEGER, s STRUCT(x DECIMAL(12,2), "y z" VARCHAR),
                         m MAP(VARCHAR, DECIMAL(18,4)), u UNION(n DECIMAL(12,2), t VARCHAR),
                         l DECIMAL(12,2)[], ar DECIMAL(10,0)[2], ls STRUCT(v DECIMAL(15,5))[])
    """)

    exec!(c, """
    INSERT INTO nested VALUES
      (1, {'x': 99999999.99, 'y z': 'q'}, MAP {'k': 99999999999999.9999},
       99999999.99::DECIMAL(12,2), [99999999.99, NULL, -21474836.49], [9999999999, -9999999999],
       [{'v': 9999999999.99999}]),
      (2, NULL, MAP {}, 'txt', [], NULL, NULL)
    """)

    assert rows(c, "SELECT * FROM nested ORDER BY id") == [
             [
               1,
               %{"x" => d("99999999.99"), "y z" => "q"},
               [{"k", d("99999999999999.9999")}],
               {"n", d("99999999.99")},
               [d("99999999.99"), nil, d("-21474836.49")],
               [d("9999999999"), d("-9999999999")],
               [%{"v" => d("9999999999.99999")}]
             ],
             [2, nil, [], {"t", "txt"}, [], nil, nil]
           ]

    assert rows(c, "SELECT histogram(a) FROM amounts WHERE id <= 2") ==
             [[[{d("-99999999.99"), 1}, {d("99999999.99"), 1}]]]
  end

  test "ordered results keep their order through the widening projection", %{c: c} do
    exec!(c, "SET preserve_insertion_order = false")

    exec!(
      c,
      "CREATE TABLE many AS SELECT i AS id, CAST(i * 4999.17 AS DECIMAL(18,2)) AS v FROM range(20000) t(i)"
    )

    sql = "SELECT id, v FROM many ORDER BY (id * 7919) % 20000 LIMIT 15000 OFFSET 7"
    result = rows(c, sql)
    expected = Enum.sort_by(Enum.map(result, &hd/1), &rem(&1 * 7919, 20_000))

    assert length(result) == 15_000
    assert Enum.map(result, &hd/1) == expected

    for [id, v] <- result do
      assert v == Decimal.mult(Decimal.new(id), Decimal.new("4999.17"))
    end
  end

  test "statements other than queries run unchanged and once", %{c: c} do
    # DML RETURNING through execute/4 is not a read; portable writes return
    # it exactly (DecimalReturningTest).
    assert rows(c, "INSERT INTO amounts (id, a) VALUES (9, 99999999.99) RETURNING a") ==
             [[{1_410_065_407, 12, 2}]]

    assert rows(
             c,
             "WITH n AS (SELECT 10 AS id) INSERT INTO amounts (id) SELECT id FROM n RETURNING id"
           ) ==
             [[10]]

    assert rows(c, "SELECT count(*) FROM amounts") == [[7]]
    assert %{columns: ["Count"]} = exec!(c, "UPDATE amounts SET g = 's' WHERE id = 10")
    assert rows(c, "SELECT count(*) FROM amounts WHERE g = 's'") == [[1]]
  end

  test "reads inside a transaction are exact", %{c: c} do
    assert {:ok, [[value]]} =
             Adapter.transaction(c, fn tx ->
               exec!(tx, "UPDATE amounts SET b = 1234567890123456.78 WHERE id = 5")
               rows(tx, "SELECT b FROM amounts WHERE id = 5")
             end)

    assert value == d("1234567890123456.78")
  end

  test "errors keep their DuckDB message", %{c: c} do
    assert {:error, "Catalog Error" <> _} = Adapter.execute(c, "SELECT * FROM missing", [], [])
    assert {:error, "Parser Error" <> _} = Adapter.execute(c, "SELECT FROM WHERE", [], [])
    assert {:error, "Invalid Input Error" <> _} = Adapter.execute(c, "SELECT $1", [1], [])
  end

  test "a query whose types are unknown is refused when it could hold a truncated value" do
    plan = %DecimalRead{kind: :unknown, sql: "SELECT 1"}

    assert {:ok, %{rows: [[1, "x"]]}} =
             DecimalRead.finish(%{rows: [[1, "x"]], columns: ["a", "b"]}, plan)

    assert {:error, %Selecto.Error{details: %{reason: :inexact_driver_decimal}}} =
             DecimalRead.finish(%{rows: [[[{1_410_065_407, 12, 2}]]], columns: ["a"]}, plan)
  end

  test "a value that does not match its column type is refused" do
    plan = %DecimalRead{kind: :read, columns: ["a"], decoders: [{:decimal, 38, 2}], decode?: true}

    assert {:error, %Selecto.Error{details: %{detail: :value_mismatch}}} =
             DecimalRead.finish(%{rows: [[{1, 12, 2}]], columns: ["a"]}, plan)

    assert {:error, %Selecto.Error{details: %{detail: :result_changed}}} =
             DecimalRead.finish(%{rows: [[1, 2]], columns: ["a", "b"]}, plan)
  end
end
