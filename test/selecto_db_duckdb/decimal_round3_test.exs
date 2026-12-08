defmodule SelectoDBDuckDB.DecimalRound3Test do
  use ExUnit.Case, async: false

  alias Selecto.Write.{Batch, Command, Error, Graph, Result}
  alias Selecto.Write.Graph.{Node, Row}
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
