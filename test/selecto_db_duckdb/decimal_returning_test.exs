defmodule SelectoDBDuckDB.DecimalReturningTest do
  use ExUnit.Case, async: false

  # Duckdbex 0.3.21 keeps only the low 32 bits of a DECIMAL whose width is
  # 10 to 18. Portable writes return such RETURNING values exactly; reads keep
  # the driver's value (README, "DECIMAL widths 10 to 18").

  alias SelectoDBDuckDB.Adapter
  alias Selecto.Write.{Batch, Command, Graph}
  alias Selecto.Write.Graph.{Binding, Node, Row}

  setup do
    {:ok, c} = Adapter.connect(database: ":memory:")

    exec!(c, """
    CREATE TABLE dr (id INTEGER PRIMARY KEY, a DECIMAL(12,2), b DECIMAL(18,4),
                     c DECIMAL(9,2), d DECIMAL(20,2), l DECIMAL(12,2)[], day DATE)
    """)

    exec!(c, """
    INSERT INTO dr VALUES
      (1, 21474836.48, 12345678901234.5678, 1234567.89, 21474836.48,
       [21474836.48, NULL], DATE '2026-12-07'),
      (2, -9999999999.99, -99999999999999.9999, -9999999.99, 5.25, NULL, NULL),
      (3, 99999999.99, 5.25, 5.25, 5.25, [], NULL)
    """)

    on_exit(fn -> Duckdbex.release(c) end)
    %{connection: c}
  end

  defp exec!(c, sql, params \\ []) do
    assert {:ok, result} = Adapter.execute(c, sql, params, [])
    result
  end

  defp rows(c, sql, params \\ []), do: exec!(c, sql, params).rows

  defp command(attrs) do
    {:ok, command} = Command.new(Map.merge(%{relation: "dr"}, attrs))
    command
  end

  defp literal(assignments),
    do: Enum.map(assignments, fn {f, v} -> %{field: f, value: {:literal, v}} end)

  defp write(c, write), do: Adapter.execute_write_unsafe(c, write, [])

  test "the driver still truncates widths 10 to 18 (revisit the repair and README when this fails)",
       %{connection: c} do
    {:ok, ref} = Duckdbex.query(c, "SELECT a FROM dr WHERE id = 1", [])
    assert Duckdbex.fetch_all(ref) == [[{-2_147_483_648, 12, 2}]]
  end

  # README "DECIMAL widths 10 to 18": reads return the driver's value. If
  # this test changes, change the README with it.
  test "reads of widths 10 to 18 keep the driver's limit", %{connection: c} do
    # 99999999.99 reads as 14100654.07; 21474836.48 as -21474836.48.
    assert rows(c, "SELECT a FROM dr WHERE id IN (1, 3) ORDER BY id") ==
             [[{-2_147_483_648, 12, 2}], [{1_410_065_407, 12, 2}]]

    assert rows(c, "SELECT max(a), min(b) FROM dr") ==
             [[{1_410_065_407, 12, 2}, {1_486_618_625, 18, 4}]]

    assert rows(c, "SELECT CASE WHEN id = 1 THEN a END FROM dr WHERE id = 1") ==
             [[{-2_147_483_648, 12, 2}]]

    assert rows(c, "SELECT a FROM dr WHERE id = 1 UNION ALL SELECT a FROM dr WHERE id = 3") ==
             [[{-2_147_483_648, 12, 2}], [{1_410_065_407, 12, 2}]]

    assert rows(c, "SELECT l FROM dr WHERE id = 1") == [[[{-2_147_483_648, 12, 2}, nil]]]

    assert rows(c, "UPDATE dr SET c = c WHERE id = 3 RETURNING a") == [[{1_410_065_407, 12, 2}]]

    # Values whose unscaled integer fits in 32 bits are exact.
    assert rows(c, "SELECT b FROM dr WHERE id = 3") == [[{52_500, 18, 4}]]

    # sum is a DECIMAL(38,s), widths 1-9 and 19-38 are exact.
    assert [[{{lower, upper}, 38, 2}]] = rows(c, "SELECT sum(a) FROM dr")
    assert upper * 18_446_744_073_709_551_616 + lower == -987_852_516_352

    assert rows(c, "SELECT c, d FROM dr WHERE id = 1") ==
             [[{123_456_789, 9, 2}, {{2_147_483_648, 0}, 20, 2}]]

    # The workaround: cast in the query.
    assert rows(c, "SELECT CAST(a AS DECIMAL(38,2)), CAST(a AS VARCHAR) FROM dr WHERE id = 3") ==
             [[{{9_999_999_999, 0}, 38, 2}, "99999999.99"]]
  end

  test "RETURNING * and named columns return widths 10 to 18 exactly", %{connection: c} do
    assert {:ok, %{rows: [row]}} =
             write(
               c,
               command(%{
                 operation: :insert,
                 assignments: literal([{"id", 7}, {"a", Decimal.new("999999999.99")}]),
                 returning: :all
               })
             )

    assert row == %{
             "id" => 7,
             "a" => {99_999_999_999, 12, 2},
             "b" => nil,
             "c" => nil,
             "d" => nil,
             "l" => nil,
             "day" => nil
           }

    assert {:ok, %{rows: [row]}} =
             write(
               c,
               command(%{
                 operation: :update,
                 predicate: {:eq, {:field, "id"}, {:literal, 1}},
                 assignments: literal([{"c", Decimal.new("1.5")}]),
                 returning: [:b, :a, :c, :d, :l, :day]
               })
             )

    assert row == %{
             "a" => {2_147_483_648, 12, 2},
             "b" => {123_456_789_012_345_678, 18, 4},
             "c" => {150, 9, 2},
             "d" => {{2_147_483_648, 0}, 20, 2},
             "l" => [{2_147_483_648, 12, 2}, nil],
             "day" => {2026, 12, 7}
           }

    assert {:ok, %{rows: [row]}} =
             write(
               c,
               command(%{
                 operation: :upsert,
                 assignments: literal([{"id", 2}, {"b", Decimal.new("-12345678901234.5678")}]),
                 metadata: %{conflict_target: ["id"], upsert_update_fields: ["b"]},
                 returning: [:b]
               })
             )

    assert row == %{"b" => {-123_456_789_012_345_678, 18, 4}}

    assert {:ok, %{rows: [row], affected_rows: 1}} =
             write(
               c,
               command(%{
                 operation: :delete,
                 predicate: {:eq, {:field, "id"}, {:literal, 2}},
                 returning: [:a]
               })
             )

    assert row == %{"a" => {-999_999_999_999, 12, 2}}
  end

  test "a batch returns each command's values exactly", %{connection: c} do
    {:ok, batch} =
      Batch.new([
        command(%{
          operation: :insert,
          assignments: literal([{"id", 20}, {"a", Decimal.new("9999999999.99")}]),
          returning: [:a]
        }),
        command(%{
          operation: :update,
          predicate: {:eq, {:field, "id"}, {:literal, 20}},
          assignments: literal([{"a", Decimal.new("-9999999999.99")}]),
          returning: :all
        })
      ])

    assert {:ok, [first, second]} = write(c, batch)
    assert first.rows == [%{"a" => {999_999_999_999, 12, 2}}]
    assert [%{"a" => {-999_999_999_999, 12, 2}, "id" => 20}] = second.rows
  end

  test "writes with nothing to repair return what the driver returns", %{connection: c} do
    assert {:ok, %{rows: [row]}} =
             write(
               c,
               command(%{
                 operation: :update,
                 predicate: {:eq, {:field, "id"}, {:literal, 3}},
                 assignments: literal([{"c", Decimal.new("2.5")}]),
                 returning: [:id, :b, :c, :d, :day, :l]
               })
             )

    assert row == %{
             "id" => 3,
             "b" => {52_500, 18, 4},
             "c" => {250, 9, 2},
             "d" => {{525, 0}, 20, 2},
             "day" => nil,
             "l" => []
           }

    assert {:ok, %{rows: [], affected_rows: 0}} =
             write(
               c,
               command(%{
                 operation: :update,
                 predicate: {:eq, {:field, "id"}, {:literal, 999}},
                 assignments: literal([{"c", Decimal.new("2.5")}]),
                 expected_cardinality: :many,
                 returning: :all
               })
             )
  end

  test "a guarded write re-reads the written row by its exact key", %{connection: c} do
    exec!(c, "CREATE TABLE gk (k DECIMAL(12,2) PRIMARY KEY, site VARCHAR, v INTEGER)")
    exec!(c, "INSERT INTO gk VALUES (21474836.48, 'S1', 1), (-21474836.48, 'S1', 2)")
    scope = {:eq, {:field, "site"}, {:literal, "S1"}}

    update = fn site, returning ->
      command(%{
        operation: :update,
        relation: "gk",
        predicate: {:and, [{:eq, {:field, "v"}, {:literal, 1}}, scope]},
        assignments: literal([{"site", site}]),
        expected_cardinality: {:exactly, 1},
        returning: returning,
        metadata: %{post_image: %{predicate: scope, key: ["k"]}}
      })
    end

    # The truncated key would match the other in-scope row; the exact key
    # finds the moved row and the write rolls back.
    for returning <- [:none, :all, [:v]] do
      assert {:error, %Selecto.Write.Error{details: %{code: :query_rule_violation}}} =
               write(c, update.("S9", returning))
    end

    assert rows(c, "SELECT site FROM gk ORDER BY v") == [["S1"], ["S1"]]

    assert {:ok, %{affected_rows: 1, rows: [%{"k" => {2_147_483_648, 12, 2}}]}} =
             write(c, update.("S1", [:k]))

    # With no row at the truncated key, an in-scope write is accepted.
    exec!(c, "DELETE FROM gk WHERE v = 2")

    for returning <- [:none, :all, [:v]] do
      assert {:ok, %{affected_rows: 1}} = write(c, update.("S1", returning))
    end
  end

  test "a graph child binds the parent's exact returned key", %{connection: c} do
    exec!(c, "CREATE TABLE par (k DECIMAL(12,2) PRIMARY KEY, name VARCHAR)")
    exec!(c, "CREATE TABLE chi (id INTEGER PRIMARY KEY, par_k DECIMAL(12,2), note VARCHAR)")

    parent =
      command(%{
        operation: :insert,
        relation: "par",
        assignments: literal([{"k", Decimal.new("21474836.48")}, {"name", "p"}]),
        returning: [:k]
      })

    child = fn id, metadata ->
      command(%{
        operation: :insert,
        relation: "chi",
        assignments: literal([{"id", id}, {"note", "c"}]),
        returning: [:id, :par_k],
        metadata: metadata
      })
    end

    # One child leaves par_k untyped; the other declares it decimal, where the
    # write compiler refuses width 10-18 driver tuples.
    kid = fn id, metadata ->
      %Row{
        id: "#{id}",
        path: ["kids", id],
        command: child.(id, metadata),
        bindings: [%Binding{field: :par_k, from_node: "root", from_row: "r", from_field: :k}]
      }
    end

    {:ok, graph} =
      Graph.new(
        [
          %Node{
            id: "root",
            path: [],
            relation: "par",
            strategy: :ordered,
            rows: [%Row{id: "r", path: [], command: parent}]
          },
          %Node{
            id: "kids",
            path: ["kids"],
            relation: "chi",
            strategy: :ordered,
            rows: [kid.(1, %{}), kid.(2, %{field_types: %{par_k: :decimal}})]
          }
        ],
        {"root", "r"},
        metadata: %{root_returning: [:k]}
      )

    # 21474836.48 is unscaled 2^31, which the driver reads as -21474836.48.
    assert {:ok, %{affected_rows: 3, rows: [%{"k" => {2_147_483_648, 12, 2}}]}} =
             write(c, graph)

    assert rows(c, "SELECT id, CAST(par_k AS VARCHAR) FROM chi ORDER BY id") ==
             [[1, "21474836.48"], [2, "21474836.48"]]

    assert rows(c, "SELECT count(*) FROM chi JOIN par ON par.k = chi.par_k") == [[2]]
  end

  test "STRUCT and MAP columns are returned unless they hold an affected value", %{
    connection: c
  } do
    exec!(c, """
    CREATE TABLE sd (id INTEGER PRIMARY KEY, s STRUCT(f DECIMAL(12,2)),
                     m MAP(INTEGER, DECIMAL(12,2)))
    """)

    insert = fn id, s, m ->
      exec!(c, "INSERT INTO sd VALUES ($1, #{s}, #{m})", [id])

      write(
        c,
        command(%{
          operation: :update,
          relation: "sd",
          predicate: {:eq, {:field, "id"}, {:literal, id}},
          assignments: literal([{"id", id}]),
          returning: :all
        })
      )
    end

    # NULL values, and values whose decimals are NULL, cannot be truncated.
    assert {:ok, %{rows: [%{"s" => nil, "m" => nil}]}} = insert.(1, "NULL", "NULL")

    assert {:ok, %{rows: [%{"s" => %{"f" => nil}, "m" => [{1, nil}]}]}} =
             insert.(2, "{'f': NULL}", "MAP([1], [NULL::DECIMAL(12,2)])")

    # A decimal inside one is refused, and the write rolled back.
    assert {:error,
            %Selecto.Write.Error{
              type: :unsupported_returning,
              details: %{reason: :inexact_driver_decimal}
            }} = insert.(3, "{'f': 1.25}", "NULL")

    assert {:error, %Selecto.Write.Error{details: %{reason: :inexact_driver_decimal}}} =
             insert.(4, "NULL", "MAP([1], [21474836.48])")

    exec!(c, "UPDATE sd SET id = id + 10 WHERE id = 3")

    assert {:error, _} =
             write(
               c,
               command(%{
                 operation: :delete,
                 relation: "sd",
                 predicate: {:eq, {:field, "id"}, {:literal, 13}},
                 returning: :all
               })
             )

    assert rows(c, "SELECT count(*) FROM sd WHERE id = 13") == [[1]]

    # Named columns that leave the struct out are returned.
    assert {:ok, %{rows: [%{"id" => 13}]}} =
             write(
               c,
               command(%{
                 operation: :update,
                 relation: "sd",
                 predicate: {:eq, {:field, "id"}, {:literal, 13}},
                 assignments: literal([{"id", 13}]),
                 returning: [:id]
               })
             )

    # UNION columns follow the same rule.
    exec!(c, "CREATE TABLE su (id INTEGER PRIMARY KEY, u UNION(n DECIMAL(12,2), t VARCHAR))")
    exec!(c, "INSERT INTO su VALUES (1, NULL), (2, 'text'), (3, 21474836.48::DECIMAL(12,2))")

    returning_u = fn id ->
      write(
        c,
        command(%{
          operation: :update,
          relation: "su",
          predicate: {:eq, {:field, "id"}, {:literal, id}},
          assignments: literal([{"id", id}]),
          returning: [:u]
        })
      )
    end

    assert {:ok, %{rows: [%{"u" => nil}]}} = returning_u.(1)
    assert {:ok, %{rows: [%{"u" => _text}]}} = returning_u.(2)
    assert {:error, %Selecto.Write.Error{type: :unsupported_returning}} = returning_u.(3)
  end

  # A DATE is {year, month, day} and an INTERVAL {months, days, micros}: in
  # October to December, or of 10 to 18 days, they have a DECIMAL(10..18)'s
  # shape. Only a column typed DECIMAL is ever converted.
  test "a graph child binds a parent's returned date, timestamp and interval", %{connection: c} do
    for {column, type, value, declared} <- [
          {"d", "DATE", "DATE '2026-12-07'", nil},
          {"d", "DATE", "DATE '2026-12-07'", :date},
          {"d", "DATE", "DATE '2026-10-31'", :date},
          {"ts", "TIMESTAMP", "TIMESTAMP '2026-12-07 10:11:12'", nil},
          {"ts", "TIMESTAMP", "TIMESTAMP '2026-12-07 10:11:12'", :naive_datetime},
          {"iv", "INTERVAL", "INTERVAL 12 DAY", nil},
          {"iv", "INTERVAL", "INTERVAL 15 DAY", nil}
        ] do
      result = bind_child(c, column, type, value, type, declared)
      assert {:ok, %{affected_rows: 2}} = result, "#{type} #{value} #{inspect(declared)}"

      assert [[true]] =
               rows(c, "SELECT par.#{column} = chi.v FROM par, chi"),
             "#{type} #{value} #{inspect(declared)}"
    end
  end

  test "a VARCHAR graph child never receives a date as a decimal", %{connection: c} do
    # Binding a DATE into a VARCHAR field fails, as on the base adapter.
    assert {:error, %Selecto.Write.Error{type: :execution_failed}} =
             bind_child(c, "d", "DATE", "DATE '2026-12-07'", "VARCHAR", nil)

    assert rows(c, "SELECT count(*) FROM chi") == [[0]]

    # A returned narrow decimal reaches a VARCHAR child as its exact value.
    assert {:ok, _} = bind_child(c, "k", "DECIMAL(12,2)", "21474836.48", "VARCHAR", nil)
    assert rows(c, "SELECT v FROM chi") == [["21474836.48"]]
  end

  defp bind_child(c, column, type, value, child_type, declared) do
    exec!(
      c,
      "CREATE OR REPLACE TABLE par (id INTEGER PRIMARY KEY, #{column} #{type}, name VARCHAR)"
    )

    exec!(c, "CREATE OR REPLACE TABLE chi (id INTEGER PRIMARY KEY, v #{child_type})")
    exec!(c, "INSERT INTO par VALUES (1, #{value}, 'old')")
    field = String.to_atom(column)

    parent =
      command(%{
        operation: :update,
        relation: "par",
        predicate: {:eq, {:field, "id"}, {:literal, 1}},
        assignments: literal([{"name", "new"}]),
        returning: [field]
      })

    child =
      command(%{
        operation: :insert,
        relation: "chi",
        assignments: literal([{"id", 1}]),
        returning: [:id],
        metadata: if(declared, do: %{field_types: %{v: declared}}, else: %{})
      })

    {:ok, graph} =
      Graph.new(
        [
          %Node{
            id: "root",
            path: [],
            relation: "par",
            strategy: :ordered,
            rows: [%Row{id: "r", path: [], command: parent}]
          },
          %Node{
            id: "kids",
            path: ["kids"],
            relation: "chi",
            strategy: :ordered,
            rows: [
              %Row{
                id: "0",
                path: ["kids", 0],
                command: child,
                bindings: [
                  %Binding{field: :v, from_node: "root", from_row: "r", from_field: field}
                ]
              }
            ]
          }
        ],
        {"root", "r"},
        metadata: %{root_returning: [field]}
      )

    write(c, graph)
  end

  test "nested values are judged by their type, not their shape", %{connection: c} do
    returned = fn type, value ->
      exec!(c, "CREATE OR REPLACE TABLE nt (id INTEGER PRIMARY KEY, x #{type})")
      exec!(c, "INSERT INTO nt VALUES (1, #{value})")

      write(
        c,
        command(%{
          operation: :update,
          relation: "nt",
          predicate: {:eq, {:field, "id"}, {:literal, 1}},
          assignments: literal([{"id", 1}]),
          returning: :all
        })
      )
    end

    # No DECIMAL value of width 10-18 in these: returned as they are.
    for {type, value} <- [
          {"STRUCT(d DATE, f DECIMAL(12,2))", "{'d': DATE '2026-12-07', 'f': NULL}"},
          {"STRUCT(t TIMESTAMP, f DECIMAL(12,2))",
           "{'t': TIMESTAMP '2026-12-07 10:00:00', 'f': NULL}"},
          {"STRUCT(i INTERVAL, f DECIMAL(12,2))", "{'i': INTERVAL 15 DAY, 'f': NULL}"},
          {"STRUCT(ds DATE[], f DECIMAL(12,2))", "{'ds': [DATE '2026-12-07'], 'f': NULL}"},
          {"MAP(DATE, DECIMAL(12,2))", "MAP {DATE '2026-12-07': NULL}"},
          {"UNION(n DECIMAL(12,2), d DATE)", "union_value(d := DATE '2026-12-07')"},
          {~s|STRUCT("DECIMAL(12,2)" INTEGER, d DATE)|,
           ~s|{'DECIMAL(12,2)': 1, 'd': DATE '2026-12-07'}|},
          {~s|STRUCT("a, b)" DATE, "q""x" DECIMAL(12,2))|,
           ~s|{'a, b)': DATE '2026-12-07', 'q"x': NULL}|},
          {"STRUCT(e ENUM('DECIMAL(12,2)', 'b'), f DECIMAL(12,2))", "{'e': 'b', 'f': NULL}"},
          {"STRUCT(w DECIMAL(19,2), s DECIMAL(9,2), f DECIMAL(12,2))",
           "{'w': 21474836.48, 's': 1.25, 'f': NULL}"}
        ] do
      assert {:ok, %{rows: [%{"x" => x}]}} = returned.(type, value), type
      assert x != nil
    end

    # A non-NULL DECIMAL of width 10-18 anywhere in them is refused.
    for {type, value} <- [
          {"STRUCT(d DATE, f DECIMAL(12,2))", "{'d': DATE '2026-02-07', 'f': 0}"},
          {"MAP(DATE, DECIMAL(12,2))", "MAP {DATE '2026-02-07': 1.25}"},
          {"MAP(DECIMAL(12,2), DATE)", "MAP {1.25: DATE '2026-02-07'}"},
          {"UNION(n DECIMAL(12,2), d DATE)", "union_value(n := 21474836.48)"},
          {~s|STRUCT("q""x" DECIMAL(12,2))[]|, ~s|[{'q"x': NULL}, {'q"x': 5}]|},
          {"STRUCT(a STRUCT(b MAP(INTEGER, DECIMAL(18,4)[])))",
           "{'a': {'b': MAP {1: [NULL, 1.5]}}}"}
        ] do
      assert {:error, %Selecto.Write.Error{type: :unsupported_returning}} =
               returned.(type, value),
             type
    end
  end
end
