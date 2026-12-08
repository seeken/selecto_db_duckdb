defmodule SelectoDBDuckDB.DecimalWriteTest do
  use ExUnit.Case, async: false

  alias Selecto.Write.{Batch, Command, Error, Graph, Result}
  alias Selecto.Write.Graph.{Binding, Node, Row}
  alias SelectoDBDuckDB.{Adapter, WriteCompiler}

  setup do
    {:ok, conn} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(conn) end)
    %{conn: conn}
  end

  test "decimal assignments keep exact values across column widths and input types", %{conn: c} do
    for {width, scale, texts} <- [
          {38, 4, ~w(12.3456 0.0001 -12.3456 0 -0.0000 0.0001000 -0.0001 99999999.9999)},
          {38, 0,
           ~w(99999999999999999999999999999999999999 -99999999999999999999999999999999999999)},
          {38, 4, ~w(9999999999999999999999999999999999.0001)},
          {38, 12, ~w(12.123456789012 -0.000000000001 99999999999999999999999999.999999999999)},
          {38, 38,
           ~w(0.00000000000000000000000000000000000001 -0.99999999999999999999999999999999999999)},
          {18, 3, ~w(999999999999999.999 -999999999999999.999 0.001)},
          {4, 2, ~w(99.99 -99.99 0.01)},
          {12, 4, ~w(99999999.9999 -99999999.9999 0.0001)}
        ] do
      sql!(c, "DROP TABLE IF EXISTS d")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(#{width},#{scale}))")

      for text <- texts, value <- [dec(text), text] do
        sql!(c, "DELETE FROM d")

        assert {:ok, %Result{affected_rows: 1, rows: [%{"v" => returned}]}} =
                 Adapter.execute_write_unsafe(c, insert(1, value), [])

        expected =
          scalar(c, "SELECT CAST(CAST('#{text}' AS DECIMAL(#{width},#{scale})) AS VARCHAR)")

        assert stored(c, 1) == expected, inspect({text, value, scale})

        if width > 18 or
             abs(Decimal.to_integer(Decimal.mult(dec(expected), dec("1e#{scale}")))) <
               2_147_483_648 do
          assert Decimal.equal?(decoded(returned), dec(expected))
        end
      end
    end

    sql!(c, "DROP TABLE d")
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")

    for value <- [12, -12, 0, 12.3456, -0.0001, 0.0, 12.34565, -12.34565, nil] do
      sql!(c, "DELETE FROM d")
      assert {:ok, _} = Adapter.execute_write_unsafe(c, insert(1, value), [])

      text =
        if is_float(value),
          do: Decimal.to_string(Decimal.from_float(value)),
          else: to_string(value)

      expected =
        if is_nil(value),
          do: nil,
          else: scalar(c, "SELECT CAST(CAST('#{text}' AS DECIMAL(12,4)) AS VARCHAR)")

      assert stored(c, 1) == expected
    end
  end

  test "decimal typing ignores ambient precision and accepts string field metadata", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,12))")
    text = "99999999999999999999999999.123456789012"

    command = %{
      insert(1, dec(text))
      | metadata: %{field_types: %{"id" => "integer", "v" => "decimal"}}
    }

    Decimal.Context.with(%{Decimal.Context.get() | precision: 3}, fn ->
      assert {:ok, _} = Adapter.execute_write_unsafe(c, command, [])
      assert stored(c, 1) == text
    end)
  end

  test "integer decimal input above double's exact range stays exact", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,0))")

    for value <- [
          9_007_199_254_740_993,
          9_223_372_036_854_775_807,
          99_999_999_999_999_999_999_999_999_999_999_999_999,
          -99_999_999_999_999_999_999_999_999_999_999_999_999
        ] do
      sql!(c, "DELETE FROM d")
      assert {:ok, _} = Adapter.execute_write_unsafe(c, insert(1, value), [])
      assert stored(c, 1) == Integer.to_string(value)
    end
  end

  test "update and both upsert branches retain fractions and returning values", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")
    assert {:ok, _} = Adapter.execute_write_unsafe(c, insert(1, dec("12.3456")), [])
    update = update(1, dec("0.0001"))

    assert {:ok, %Result{rows: [%{"v" => returned}]}} =
             Adapter.execute_write_unsafe(c, update, [])

    assert Decimal.equal?(decoded(returned), dec("0.0001"))
    assert stored(c, 1) == "0.0001"

    for {id, value} <- [{1, "-12.3456"}, {2, "0.0001"}] do
      command = %{
        insert(id, dec(value))
        | operation: :upsert,
          metadata: Map.merge(types(), %{conflict_target: [:id], upsert_update_fields: [:v]})
      }

      assert {:ok, _} = Adapter.execute_write_unsafe(c, command, [])
      assert stored(c, id) == value
    end
  end

  test "atomic batches preserve decimals and roll back a later overflow", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")
    {:ok, batch} = Batch.new([insert(1, dec("12.3456")), insert(2, dec("0.0001"))])
    assert {:ok, [_, _]} = Adapter.execute_write_unsafe(c, batch, [])
    assert stored(c, 1) == "12.3456"
    assert stored(c, 2) == "0.0001"

    {:ok, batch} = Batch.new([update(1, dec("9.8765")), insert(3, dec("100000000"))])
    assert {:error, %Error{type: :execution_failed}} = Adapter.execute_write_unsafe(c, batch, [])
    assert stored(c, 1) == "12.3456"
    assert scalar(c, "SELECT count(*) FROM d") == 2
  end

  test "graph rows and nested child bindings use the same exact compiler", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")
    sql!(c, "CREATE TABLE children(id INTEGER PRIMARY KEY, parent_id INTEGER, v DECIMAL(38,12))")
    child = %{insert(2, dec("0.123456789012")) | relation: :children}

    nodes = [
      %Node{
        id: "parent",
        path: [],
        relation: :d,
        strategy: :ordered,
        rows: [%Row{id: "p", path: [], command: insert(1, dec("12.3456"))}]
      },
      %Node{
        id: "child",
        path: [:children],
        relation: :children,
        strategy: :ordered,
        rows: [
          %Row{
            id: "c",
            path: [:children, 0],
            command: child,
            bindings: [
              %Binding{field: :parent_id, from_node: "parent", from_row: "p", from_field: :id}
            ]
          }
        ]
      }
    ]

    {:ok, graph} = Graph.new(nodes, {"parent", "p"}, metadata: %{root_returning: [:id, :v]})
    assert {:ok, _} = Adapter.execute_write_unsafe(c, graph, [])
    assert stored(c, 1) == "12.3456"

    assert scalar(c, "SELECT CAST(v AS VARCHAR) FROM children WHERE parent_id=1") ==
             "0.123456789012"
  end

  test "decimal foreign-key guards compare the unrounded parameter", %{conn: c} do
    sql!(c, "CREATE TABLE parents(v DECIMAL(12,4) PRIMARY KEY)")
    sql!(c, "INSERT INTO parents VALUES(12.3456), (0.0001)")
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")
    guard = %{field: :v, relation: :parents, target_field: :v}

    for {{value, expected}, id} <-
          Enum.with_index(
            [
              {dec("12.3456"), "12.3456"},
              {dec("0.0001"), "0.0001"},
              {"12.3456", "12.3456"},
              {0.0001, "0.0001"}
            ],
            1
          ) do
      command = %{insert(id, value) | metadata: Map.put(types(), :foreign_key_guards, [guard])}
      assert {:ok, _} = Adapter.execute_write_unsafe(c, command, [])
      assert stored(c, id) == expected
    end

    # A finer parameter must not become equal by casting to the parent's scale.
    command = %{
      insert(9, dec("12.34561"))
      | metadata: Map.put(types(), :foreign_key_guards, [guard])
    }

    assert {:error, %Error{type: :cardinality_mismatch}} =
             Adapter.execute_write_unsafe(c, command, [])

    assert scalar(c, "SELECT count(*) FROM d") == 4
  end

  test "guards without field metadata preserve inferred decimal assignments", %{conn: c} do
    sql!(c, "CREATE TABLE parents(v DECIMAL(12,4) PRIMARY KEY)")
    sql!(c, "INSERT INTO parents VALUES(12.3456)")
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")

    command = %{
      insert(1, dec("12.3456"))
      | metadata: %{foreign_key_guards: [%{field: :v, relation: :parents, target_field: :v}]}
    }

    assert {:ok, _} = Adapter.execute_write_unsafe(c, command, [])
    assert stored(c, 1) == "12.3456"
  end

  test "predicates and post-image rules compare exact decimal values", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")
    sql!(c, "INSERT INTO d VALUES(1,12.3456)")

    command = %{
      update(1, dec("0.0001"))
      | predicate: {:eq, {:field, :v}, {:literal, dec("12.3456")}},
        metadata:
          Map.put(types(), :post_image, %{
            key: ["id"],
            predicate: {:eq, {:field, :v}, {:literal, dec("0.0001")}}
          })
    }

    assert {:ok, _} = Adapter.execute_write_unsafe(c, command, [])
    assert stored(c, 1) == "0.0001"
    rejected = %{command | predicate: {:eq, {:field, :v}, {:literal, dec("0.00011")}}}

    assert {:error, %Error{type: :cardinality_mismatch}} =
             Adapter.execute_write_unsafe(c, rejected, [])

    assert stored(c, 1) == "0.0001"
  end

  test "field assignments do not introduce an intermediate decimal scale", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4), other DECIMAL(12,4))")
    sql!(c, "INSERT INTO d VALUES(1,0,12.3456)")
    assert {:ok, _} = Adapter.execute_write_unsafe(c, update(1, {:field, :other}), [])
    assert stored(c, 1) == "12.3456"
  end

  test "excess scale follows native rounding and overflow is typed and atomic", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")

    for text <- ~w(12.34565 -12.34565 0.00005 -0.00005 12.345649) do
      sql!(c, "DELETE FROM d")
      assert {:ok, _} = Adapter.execute_write_unsafe(c, insert(1, dec(text)), [])
      assert stored(c, 1) == scalar(c, "SELECT CAST(CAST('#{text}' AS DECIMAL(12,4)) AS VARCHAR)")
    end

    before = stored(c, 1)

    for {value, type} <- [
          {dec("100000000"), :execution_failed},
          {"100000000", :execution_failed},
          {dec("1e38"), :invalid_value},
          {"1e38", :invalid_value},
          {dec("-1e38"), :invalid_value}
        ] do
      assert {:error, %Error{type: ^type}} = Adapter.execute_write_unsafe(c, update(1, value), [])
      assert stored(c, 1) == before
    end
  end

  test "read filters and VALUES parameters retain scale without assignment casts", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,12))")
    sql!(c, "INSERT INTO d VALUES(1,12.123456789012)")

    for {text, expected} <- [{"12.123456789012", 1}, {"12.123456789013", 0}] do
      {sql, params} =
        Selecto.SQL.Params.finalize(["SELECT count(*) FROM d WHERE v = ", {:param, dec(text)}],
          adapter: Adapter
        )

      assert {:ok, %{rows: [[^expected]]}} = Adapter.execute(c, sql, params, [])
    end

    {sql, params} =
      Selecto.SQL.Params.finalize(
        ["SELECT CAST(v AS VARCHAR) FROM (VALUES (", {:param, dec("0.123456789012")}, ")) t(v)"],
        adapter: Adapter
      )

    assert {:ok, %{rows: [["0.123456789012"]]}} = Adapter.execute(c, sql, params, [])
  end

  test "every scalar input form survives update, upsert, batch and graph rows", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")
    sql!(c, "INSERT INTO d VALUES(1,0)")

    for {value, expected} <- [
          {dec("12.3456"), "12.3456"},
          {"0.0001", "0.0001"},
          {12.3456, "12.3456"},
          {12, "12.0000"}
        ] do
      assert {:ok, _} = Adapter.execute_write_unsafe(c, update(1, value), [])
      assert stored(c, 1) == expected

      upsert = %{
        insert(1, value)
        | operation: :upsert,
          metadata: Map.merge(types(), %{conflict_target: [:id], upsert_update_fields: [:v]})
      }

      assert {:ok, _} = Adapter.execute_write_unsafe(c, upsert, [])
      assert stored(c, 1) == expected
      {:ok, batch} = Batch.new([update(1, value)])
      assert {:ok, [_]} = Adapter.execute_write_unsafe(c, batch, [])
      assert stored(c, 1) == expected

      node = %Node{
        id: "root",
        path: [],
        relation: :d,
        strategy: :ordered,
        rows: [%Row{id: "root", path: [], command: update(1, value)}]
      }

      {:ok, graph} = Graph.new([node], {"root", "root"}, metadata: %{root_returning: [:id, :v]})
      assert {:ok, _} = Adapter.execute_write_unsafe(c, graph, [])
      assert stored(c, 1) == expected
    end
  end

  test "out-of-range Decimal parameters are typed in values, contexts, predicates and guards", %{
    conn: c
  } do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")
    sql!(c, "INSERT INTO d VALUES(1,12.3456)")
    sql!(c, "CREATE TABLE parents(v DECIMAL(12,4), tenant DECIMAL(12,4))")
    bad = dec("1e38")

    guard = %{
      field: :v,
      relation: :parents,
      target_field: :v,
      tenant_field: :tenant,
      tenant_value: bad
    }

    commands = [
      update(1, bad),
      update(1, {:context, :value}),
      %{update(1, dec("0.0001")) | predicate: {:eq, {:field, :v}, {:literal, bad}}},
      %{insert(2, dec("0.0001")) | metadata: Map.put(types(), :foreign_key_guards, [guard])}
    ]

    for command <- commands do
      assert {:error, %Error{type: :invalid_value}} =
               Adapter.execute_write_unsafe(c, command, context: %{value: bad})

      assert stored(c, 1) == "12.3456"
    end
  end

  test "compilation uses the same exact decimal for assignment and guard on every scalar write" do
    for {value, expected, scale} <- [
          {dec("12.3456"), "12.3456", 4},
          {"12.3456", "12.3456", 4},
          {12.3456, "12.3456", 4},
          {12, "12", 0}
        ],
        operation <- [:insert, :update, :upsert] do
      assert {:ok, statement} = WriteCompiler.compile(guarded(operation, value), [])
      refute statement.text =~ ~r/AS DECIMAL\)/
      assert statement.text =~ "DECIMAL(38,#{scale})"
      assert length(statement.params) == 3
      assert [assignment, guard] = Enum.filter(statement.params, &is_struct(&1, Decimal))
      assert assignment == guard
      assert Decimal.equal?(assignment, dec(expected))
    end
  end

  test "text float and Decimal guards refuse differences beyond parent scale on every write branch",
       %{conn: c} do
    for {parent_scale, child_scale, text} <- [
          {2, 2, "1.0001"},
          {2, 4, "1.0001"},
          {2, 2, "1.001"},
          {2, 3, "1.001"},
          {4, 4, "1.00001"}
        ] do
      sql!(c, "DROP TABLE IF EXISTS d")
      sql!(c, "DROP TABLE IF EXISTS parents")
      sql!(c, "CREATE TABLE parents(v DECIMAL(12,#{parent_scale}))")
      sql!(c, "INSERT INTO parents VALUES (1), (2.5)")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,#{child_scale}))")
      sql!(c, "INSERT INTO d VALUES (1,2.5)")
      before = stored(c, 1)

      for value <- [text, String.to_float(text), dec(text)],
          operation <- [:insert, :update, :upsert] do
        command = guarded(operation, value)

        assert {:error, %Error{type: :cardinality_mismatch}} =
                 Adapter.execute_write_unsafe(c, command, [])

        assert stored(c, 1) == before
        assert scalar(c, "SELECT count(*) FROM d") == 1
      end
    end
  end

  test "float guards cannot match a different integer above double precision", %{conn: c} do
    sql!(c, "CREATE TABLE parents(v DECIMAL(38,0))")
    sql!(c, "INSERT INTO parents VALUES (9007199254740993)")
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,0))")
    sql!(c, "INSERT INTO d VALUES (1,0)")

    for operation <- [:insert, :update, :upsert] do
      assert {:error, %Error{type: :cardinality_mismatch}} =
               Adapter.execute_write_unsafe(c, guarded(operation, 9_007_199_254_740_992.0), [])

      assert stored(c, 1) == "0"
      assert scalar(c, "SELECT count(*) FROM d") == 1
    end
  end

  test "floats store their shortest decimal digits at high scales", %{conn: c} do
    for {scale, values} <- [{38, [0.1, 0.5, 0.25, 1.0e-7]}, {24, [0.1, 0.5]}, {20, [99.995]}] do
      sql!(c, "DROP TABLE IF EXISTS d")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,#{scale}))")

      for value <- values do
        sql!(c, "DELETE FROM d")
        assert {:ok, _} = Adapter.execute_write_unsafe(c, insert(1, value), [])

        expected =
          Decimal.Context.with(%{Decimal.Context.get() | precision: 80}, fn ->
            Decimal.from_float(value) |> Decimal.round(scale) |> Decimal.to_string(:normal)
          end)

        expected = if scale == 38, do: String.replace_prefix(expected, "0.", "."), else: expected
        assert stored(c, 1) == expected
      end
    end
  end

  test "invalid decimal scalar inputs refuse with invalid_value during compilation", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,4))")
    sql!(c, "INSERT INTO d VALUES (1,2.5)")
    wide = "123456789012345678901234567890123456789"

    for value <- [
          true,
          false,
          ~D[2026-01-01],
          %{},
          [],
          "",
          " ",
          "1_000",
          "1,000",
          "0x10",
          "NaN",
          "inf",
          "-inf",
          "1.0junk",
          "1e6145",
          "1e-6145",
          "1\u00a0",
          "\u00a01",
          wide,
          dec(wide),
          String.to_integer(wide),
          dec("NaN"),
          dec("Infinity"),
          1.0e100
        ],
        operation <- [:insert, :update, :upsert],
        wrapped <- [value, {:literal, value}, {:context, :v}] do
      command = if operation == :update, do: update(1, wrapped), else: insert(2, wrapped)

      command =
        if operation == :upsert,
          do: %{
            command
            | operation: :upsert,
              metadata: Map.merge(types(), %{conflict_target: [:id], upsert_update_fields: [:v]})
          },
          else: command

      assert {:error, %Error{type: :invalid_value}} =
               WriteCompiler.compile(command, context: %{v: value})

      assert {:error, %Error{type: :invalid_value}} =
               Adapter.execute_write_unsafe(c, command, context: %{v: value})

      assert stored(c, 1) == "2.5000"
      assert scalar(c, "SELECT count(*) FROM d") == 1
    end
  end

  test "plain decimal text including ASCII whitespace normalizes to exact guard parameters" do
    for {text, expected} <- [
          {" \t\r\n+1.00\v\f", "1.00"},
          {".5", "0.5"},
          {"5.", "5"},
          {"1E-4", "0.0001"},
          {"-2.5e+1", "-25"}
        ] do
      assert {:ok, statement} = WriteCompiler.compile(guarded(:insert, text), [])
      assert [2, %Decimal{} = assignment, %Decimal{} = guard] = statement.params
      assert assignment == guard
      assert Decimal.equal?(assignment, dec(expected))
    end
  end

  defp guarded(operation, value) do
    command =
      if operation == :update,
        do: update(1, value),
        else: insert(if(operation == :insert, do: 2, else: 1), value)

    %{
      command
      | operation: operation,
        metadata:
          Map.merge(types(), %{
            foreign_key_guards: [%{field: :v, relation: :parents, target_field: :v}],
            conflict_target: [:id],
            upsert_update_fields: [:v]
          })
    }
  end

  defp dec(text), do: Decimal.new(text, max_digits: 80)
  defp types, do: %{field_types: %{id: :integer, v: :decimal}}

  defp insert(id, value),
    do: %Command{
      operation: :insert,
      relation: :d,
      assignments: [%{field: :id, value: id}, %{field: :v, value: value}],
      metadata: types(),
      returning: [:id, :v]
    }

  defp update(id, value),
    do: %Command{
      operation: :update,
      relation: :d,
      assignments: [%{field: :v, value: value}],
      predicate: {:eq, {:field, :id}, id},
      metadata: types(),
      returning: [:id, :v]
    }

  defp sql!(c, sql), do: assert({:ok, _} = Adapter.execute(c, sql, [], []))

  defp scalar(c, sql) do
    assert {:ok, %{rows: [[value]]}} = Adapter.execute(c, sql, [], [])
    value
  end

  defp stored(c, id), do: scalar(c, "SELECT CAST(v AS VARCHAR) FROM d WHERE id=#{id}")

  defp decoded({{low, high}, _width, scale}),
    do: Decimal.new(if(high < 0, do: -1, else: 1), abs(high * Integer.pow(2, 64) + low), -scale)

  defp decoded({coef, _width, scale}),
    do: Decimal.new(if(coef < 0, do: -1, else: 1), abs(coef), -scale)
end
