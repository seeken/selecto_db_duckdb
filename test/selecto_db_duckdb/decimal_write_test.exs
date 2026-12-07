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
    for {scale, texts} <- [
          {4, ~w(12.3456 0.0001 -12.3456 0 -0.0000 0.0001000 -0.0001 99999999.9999)},
          {0, ~w(99999999999999999999999999999999999999 -99999999999999999999999999999999999999)},
          {4, ~w(9999999999999999999999999999999999.0001)},
          {12, ~w(12.123456789012 -0.000000000001 99999999999999999999999999.999999999999)},
          {38,
           ~w(0.00000000000000000000000000000000000001 -0.99999999999999999999999999999999999999)}
        ] do
      sql!(c, "DROP TABLE IF EXISTS d")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,#{scale}))")

      for text <- texts, value <- [dec(text), text] do
        sql!(c, "DELETE FROM d")

        assert {:ok, %Result{affected_rows: 1, rows: [%{"v" => returned}]}} =
                 Adapter.execute_write_unsafe(c, insert(1, value), [])

        expected = scalar(c, "SELECT CAST(CAST('#{text}' AS DECIMAL(38,#{scale})) AS VARCHAR)")
        assert stored(c, 1) == expected, inspect({text, value, scale})
        assert Decimal.equal?(decoded(returned), dec(expected))
      end
    end

    sql!(c, "DROP TABLE d")
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")

    for value <- [12, -12, 0, 12.3456, -0.0001, 0.0, 12.34565, -12.34565, nil] do
      sql!(c, "DELETE FROM d")
      assert {:ok, _} = Adapter.execute_write_unsafe(c, insert(1, value), [])
      # DuckDB's own source-type conversion is the oracle, especially for DOUBLE.
      source = if is_float(value), do: "CAST(#{inspect(value)} AS DOUBLE)", else: inspect(value)

      expected =
        if is_nil(value),
          do: nil,
          else: scalar(c, "SELECT CAST(CAST(#{source} AS DECIMAL(12,4)) AS VARCHAR)")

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

    for {value, id} <- Enum.with_index([dec("12.3456"), dec("0.0001"), "12.3456", 0.0001], 1) do
      command = %{insert(id, value) | metadata: Map.put(types(), :foreign_key_guards, [guard])}
      assert {:ok, _} = Adapter.execute_write_unsafe(c, command, [])
      assert stored(c, id) in ["12.3456", "0.0001"]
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

    for value <- [dec("100000000"), "100000000", dec("1e38"), "1e38", dec("-1e38")] do
      assert {:error, %Error{}} = Adapter.execute_write_unsafe(c, update(1, value), [])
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

  test "compilation never emits a bare decimal assignment or guard cast" do
    command = %{
      insert(1, dec("12.3456"))
      | metadata:
          Map.put(types(), :foreign_key_guards, [%{field: :v, relation: :p, target_field: :v}])
    }

    assert {:ok, statement} = WriteCompiler.compile(command, [])
    refute statement.text =~ ~r/AS DECIMAL\)/
    assert statement.text =~ "DECIMAL(38,4)"
    assert length(statement.params) == 3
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
