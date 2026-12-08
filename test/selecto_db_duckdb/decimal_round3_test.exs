defmodule SelectoDBDuckDB.DecimalRound3Test do
  use ExUnit.Case, async: false

  alias Selecto.Write.{Batch, Command, Error, Graph, Result}
  alias Selecto.Write.Graph.{Binding, Node, Row}
  alias SelectoDBDuckDB.{Adapter, WriteCompiler}

  setup do
    {:ok, conn} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(conn) end)
    %{conn: conn}
  end

  test "NULL assignments preserve compilation and storage on every write branch", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")

    for branch <- [:insert, :update, :upsert_insert, :upsert_conflict],
        value <- [nil, {:literal, nil}, {:context, :v}] do
      reset(c, branch)
      command = command(branch, value)
      assert {:ok, statement} = WriteCompiler.compile(command, context: %{v: nil})
      expected_params = if branch == :update, do: [nil, 1], else: [1, nil]
      assert statement.params == expected_params

      assert statement.text =~
               "(SELECT CAST($#{if branch == :update, do: 1, else: 2} AS VARCHAR))"

      assert {:ok, %Result{affected_rows: 1, rows: [%{"v" => nil}]}} =
               Adapter.execute_write_unsafe(c, command, context: %{v: nil})

      assert rows(c, "SELECT id, CAST(v AS VARCHAR) FROM d") == [[1, nil]]
    end
  end

  test "NULL foreign-key guards keep the prior cardinality refusal rather than skipping", %{
    conn: c
  } do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")
    sql!(c, "CREATE TABLE parents(v DECIMAL(12,4), tenant INTEGER)")
    sql!(c, "INSERT INTO parents VALUES(NULL,7),(2.5,7)")

    for branch <- [:insert, :update, :upsert_insert, :upsert_conflict],
        value <- [nil, {:literal, nil}, {:context, :v}],
        tenant <- [false, true] do
      reset(c, branch)
      before = rows(c, "SELECT id, CAST(v AS VARCHAR) FROM d")
      guard = %{field: :v, relation: :parents, target_field: :v}

      guard =
        if tenant, do: Map.merge(guard, %{tenant_field: :tenant, tenant_value: 7}), else: guard

      command = command(branch, value)
      command = %{command | metadata: Map.put(command.metadata, :foreign_key_guards, [guard])}
      assert {:ok, statement} = WriteCompiler.compile(command, context: %{v: nil})
      assert statement.text =~ "EXISTS (SELECT 1 FROM"
      assert Enum.count(statement.params, &is_nil/1) == 2

      assert {:error, %Error{type: :cardinality_mismatch}} =
               Adapter.execute_write_unsafe(c, command, context: %{v: nil})

      assert rows(c, "SELECT id, CAST(v AS VARCHAR) FROM d") == before
    end
  end

  test "NULL direct literal and context values work in batches and graph rows", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4))")

    for branch <- [:insert, :update, :upsert_insert, :upsert_conflict],
        value <- [nil, {:literal, nil}, {:context, :v}],
        container <- [:batch, :graph] do
      reset(c, branch)
      command = command(branch, value)

      write =
        case container do
          :batch ->
            {:ok, batch} = Batch.new([command])
            batch

          :graph ->
            node = %Node{
              id: "root",
              path: [],
              relation: :d,
              strategy: :ordered,
              rows: [%Row{id: "root", path: [], command: command}]
            }

            {:ok, graph} =
              Graph.new([node], {"root", "root"}, metadata: %{root_returning: [:id, :v]})

            graph
        end

      assert {:ok, _} = Adapter.execute_write_unsafe(c, write, context: %{v: nil})
      assert rows(c, "SELECT id, CAST(v AS VARCHAR) FROM d") == [[1, nil]]
    end
  end

  test "NULL reaches native NOT NULL enforcement", %{conn: c} do
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(12,4) NOT NULL)")

    for branch <- [:insert, :update, :upsert_insert, :upsert_conflict] do
      reset(c, branch)
      before = rows(c, "SELECT id, CAST(v AS VARCHAR) FROM d")
      assert {:ok, _} = WriteCompiler.compile(command(branch, nil), [])

      assert {:error, %Error{type: :execution_failed}} =
               Adapter.execute_write_unsafe(c, command(branch, nil), [])

      assert rows(c, "SELECT id, CAST(v AS VARCHAR) FROM d") == before
    end
  end

  for {width, scale, values} <- [
        {4, 2, ~w(99.99 -99.99 0.01 -0.01 0.00)},
        {9, 2, ~w(9999999.99 -9999999.99 0.01 -0.01 0.00)},
        {19, 4, ~w(999999999999999.9999 -999999999999999.9999 0.0001 -0.0001 0.0000)},
        {38, 10,
         ~w(9999999999999999999999999999.9999999999 -9999999999999999999999999999.9999999999 0.0000000001 -0.0000000001 0.0000000000 1844674407.3709551615 1844674407.3709551616 -1844674407.3709551616 -1844674407.3709551617)}
      ] do
    @width width
    @scale scale
    @values values
    test "graph returned DECIMAL(#{width},#{scale}) parent keys bind exactly at both ends", %{
      conn: c
    } do
      sql!(c, "CREATE TABLE parents(v DECIMAL(#{@width},#{@scale}) PRIMARY KEY)")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(#{@width},#{@scale}))")

      for text <- @values, guarded <- [false, true] do
        sql!(c, "DELETE FROM d")
        sql!(c, "DELETE FROM parents")
        assert {:ok, _} = Adapter.execute_write_unsafe(c, key_graph(text, guarded), [])
        assert rows(c, "SELECT CAST(v AS VARCHAR) FROM parents") == [[text]]
        assert rows(c, "SELECT CAST(v AS VARCHAR) FROM d") == [[text]]
        # Compare the actual native tuple to the same row's text through normal
        # assignment compilation, rather than decoding with a test-only helper.
        assert [[tuple, ^text]] = rows(c, "SELECT v, CAST(v AS VARCHAR) FROM parents")
        assert {:ok, statement} = WriteCompiler.compile(command(:update, tuple), [])
        assert [%Decimal{} = parameter, 1] = statement.params
        assert Decimal.equal?(parameter, Decimal.new(text, max_digits: 80))
      end
    end
  end

  for {width, scale, texts} <- [
        {12, 4, ~w(12.3456 -12.3456 99999999.9999 -99999999.9999)},
        {18, 3, ~w(0.001 -0.001 123456789012345.678 -123456789012345.678)}
      ] do
    @width width
    @scale scale
    @texts texts
    test "graph DECIMAL(#{width},#{scale}) returned keys refuse with guidance and roll back", %{
      conn: c
    } do
      sql!(c, "CREATE TABLE parents(v DECIMAL(#{@width},#{@scale}) PRIMARY KEY)")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(#{@width},#{@scale}))")

      for text <- @texts, guarded <- [false, true] do
        assert {:error, %Error{type: :invalid_value, message: message, details: details}} =
                 Adapter.execute_write_unsafe(c, key_graph(text, guarded), [])

        assert message =~ "driver cannot return decimal widths 10 to 18 exactly"
        assert message =~ "pass the value itself"
        assert message =~ "19 or more digits"
        assert details.reason == :inexact_driver_decimal
        assert details.width == @width
        assert rows(c, "SELECT count(*) FROM parents") == [[0]]
        assert rows(c, "SELECT count(*) FROM d") == [[0]]
      end
    end
  end

  test "trusted returned tuples normalize exactly for every width and scalar write form", %{
    conn: c
  } do
    for width <- Enum.to_list(1..9) ++ Enum.to_list(19..38), scale <- [0, width] do
      sql!(c, "DROP TABLE IF EXISTS d")
      sql!(c, "DROP TABLE IF EXISTS parents")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(#{width},#{scale}))")
      sql!(c, "CREATE TABLE parents(v DECIMAL(#{width},#{scale}))")
      limit = Integer.pow(10, width) - 1

      for coefficient <- [limit, -limit, 0] do
        sql!(c, "DELETE FROM parents")

        text =
          Decimal.new(if(coefficient < 0, do: -1, else: 1), abs(coefficient), -scale)
          |> Decimal.to_string(:normal)

        sql!(c, "INSERT INTO parents VALUES ('#{text}')")
        assert [[tuple, expected]] = rows(c, "SELECT v, CAST(v AS VARCHAR) FROM parents")

        for branch <- [:insert, :update, :upsert_insert, :upsert_conflict],
            value <- [tuple, {:literal, tuple}, {:context, :v}] do
          sql!(c, "DELETE FROM d")
          if branch in [:update, :upsert_conflict], do: sql!(c, "INSERT INTO d VALUES(1,0)")
          cmd = command(branch, value)

          cmd = %{
            cmd
            | metadata:
                Map.put(cmd.metadata, :foreign_key_guards, [
                  %{field: :v, relation: :parents, target_field: :v}
                ])
          }

          Decimal.Context.with(%{Decimal.Context.get() | precision: 3}, fn ->
            assert {:ok, statement} = WriteCompiler.compile(cmd, context: %{v: tuple})
            assert [assignment, guard] = Enum.filter(statement.params, &is_struct(&1, Decimal))
            assert assignment == guard
            assert Decimal.equal?(assignment, Decimal.new(expected, max_digits: 80))
            assert {:ok, _} = Adapter.execute_write_unsafe(c, cmd, context: %{v: tuple})
          end)

          assert rows(c, "SELECT CAST(v AS VARCHAR) FROM d") == [[expected]]
        end
      end
    end
  end

  test "tuple validation accepts native limbs and refuses malformed forms and every truncated width" do
    assert {:ok, _} = WriteCompiler.compile(command(:insert, {{0, -1}, 20, 0}), [])

    for tuple <- [
          {},
          {1},
          {1, 4},
          {1, 4, 2, 0},
          {1.0, 4, 2},
          {"1", 4, 2},
          {1, 0, 0},
          {1, 39, 0},
          {1, 4.0, 2},
          {1, 4, -1},
          {1, 4, 5},
          {1, 4, 2.0},
          {10_000, 4, 2},
          {-10_000, 4, 2},
          {{1, 0}, 9, 2},
          {1, 19, 2},
          {{1}, 19, 2},
          {{1, 0, 0}, 19, 2},
          {{-1, 0}, 19, 2},
          {{18_446_744_073_709_551_616, 0}, 38, 2},
          {{0, 9_223_372_036_854_775_808}, 38, 2},
          {{0, -9_223_372_036_854_775_809}, 38, 2},
          {{0, 1.0}, 19, 2},
          {{1.0, 0}, 19, 2},
          {{0, 1}, 19, 2},
          {{0, -1}, 19, 2},
          {{0, 9_223_372_036_854_775_807}, 38, 2}
        ],
        branch <- [:insert, :update, :upsert_conflict],
        value <- [tuple, {:literal, tuple}, {:context, :v}] do
      assert {:error, %Error{type: :invalid_value}} =
               WriteCompiler.compile(command(branch, value), context: %{v: tuple})
    end

    for width <- 10..18, scale <- [0, width], coefficient <- [0, 1, -1] do
      assert {:error, %Error{type: :invalid_value, details: %{reason: :inexact_driver_decimal}}} =
               WriteCompiler.compile(command(:insert, {coefficient, width, scale}), [])
    end
  end

  defp key_graph(text, guarded) do
    parent = %Command{
      operation: :insert,
      relation: :parents,
      assignments: [%{field: :v, value: Decimal.new(text, max_digits: 80)}],
      metadata: %{field_types: %{v: :decimal}},
      returning: [:v]
    }

    child = command(:insert, nil)

    metadata =
      if guarded,
        do:
          Map.put(child.metadata, :foreign_key_guards, [
            %{field: :v, relation: :parents, target_field: :v}
          ]),
        else: child.metadata

    child = %{child | assignments: [%{field: :id, value: 1}], metadata: metadata}

    nodes = [
      %Node{
        id: "parent",
        path: [],
        relation: :parents,
        strategy: :ordered,
        rows: [%Row{id: "p", path: [], command: parent}]
      },
      %Node{
        id: "child",
        path: [:children],
        relation: :d,
        strategy: :ordered,
        rows: [
          %Row{
            id: "c",
            path: [:children, 0],
            command: child,
            bindings: [%Binding{field: :v, from_node: "parent", from_row: "p", from_field: :v}]
          }
        ]
      }
    ]

    {:ok, graph} = Graph.new(nodes, {"parent", "p"}, metadata: %{root_returning: [:v]})
    graph
  end

  defp command(branch, value) do
    %Command{
      operation: if(branch in [:upsert_insert, :upsert_conflict], do: :upsert, else: branch),
      relation: :d,
      assignments:
        if(branch == :update,
          do: [%{field: :v, value: value}],
          else: [%{field: :id, value: 1}, %{field: :v, value: value}]
        ),
      predicate: if(branch == :update, do: {:eq, {:field, :id}, 1}),
      metadata: %{
        field_types: %{id: :integer, v: :decimal},
        conflict_target: [:id],
        upsert_update_fields: [:v]
      },
      returning: [:id, :v]
    }
  end

  defp reset(c, branch) do
    sql!(c, "DELETE FROM d")
    if branch in [:update, :upsert_conflict], do: sql!(c, "INSERT INTO d VALUES(1,2.5)")
  end

  defp sql!(c, sql), do: assert({:ok, _} = Adapter.execute(c, sql, [], []))

  defp rows(c, sql) do
    assert {:ok, %{rows: rows}} = Adapter.execute(c, sql, [], [])
    rows
  end
end
