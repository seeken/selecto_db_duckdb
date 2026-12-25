defmodule SelectoDBDuckDB.WriteAdapterTest do
  use ExUnit.Case, async: false

  alias Selecto.Write
  alias Selecto.Write.{AdapterConformance, Batch, Command, Error, Graph, Result}
  alias Selecto.Write.Graph.{Binding, Node, Row}
  alias SelectoDBDuckDB.Adapter

  setup do
    {:ok, connection} = Adapter.connect(database: ":memory:")

    execute!(connection, "CREATE SEQUENCE item_ids START 1")

    execute!(connection, """
    CREATE TABLE items (
      id BIGINT PRIMARY KEY DEFAULT nextval('item_ids'),
      tenant_id BIGINT NOT NULL,
      external_id VARCHAR NOT NULL,
      name VARCHAR NOT NULL,
      UNIQUE (tenant_id, external_id)
    )
    """)

    execute!(connection, "CREATE SEQUENCE child_ids START 1")

    execute!(connection, """
    CREATE TABLE children (
      id BIGINT PRIMARY KEY DEFAULT nextval('child_ids'),
      tenant_id BIGINT NOT NULL,
      item_id BIGINT NOT NULL REFERENCES items(id),
      name VARCHAR NOT NULL
    )
    """)

    on_exit(fn -> Duckdbex.release(connection) end)
    %{connection: connection, selecto: %Selecto{adapter: Adapter, connection: connection}}
  end

  test "reports versioned truthful write capabilities", %{selecto: selecto} do
    assert {:ok, capabilities} = Write.capabilities(selecto)
    assert capabilities.protocol_version == 1
    assert capabilities.write_graph
    refute capabilities.prepared_candidate_state
    assert capabilities.generated_keys == :returning
    assert capabilities.merge_available
    refute capabilities.merge
    refute capabilities.merge_parameter_binding
    assert Adapter.write_capabilities(:unused).server_version == nil
  end

  test "passes portable preview conformance", %{selecto: selecto} do
    assert {:ok, report} = AdapterConformance.check(selecto)
    assert report.capabilities.dialect == :duckdb
  end

  test "typed writes preserve parameter types across wider destination columns", %{
    selecto: selecto,
    connection: connection
  } do
    execute!(
      connection,
      "CREATE TABLE typed_writes(id BIGINT PRIMARY KEY, quantity BIGINT, label VARCHAR)"
    )

    assignments = fn id, quantity, label ->
      Enum.map([id: id, quantity: quantity, label: label], fn {field, value} ->
        %{field: field, value: {:literal, value}}
      end)
    end

    metadata = %{field_types: %{id: :integer, quantity: :integer, label: :string}}

    insert =
      command!(%{
        operation: :insert,
        relation: :typed_writes,
        assignments: assignments.(1, 7, nil),
        metadata: metadata,
        returning: [:id, :quantity, :label]
      })

    assert {:ok, %Result{affected_rows: 1, rows: [%{"id" => 1, "quantity" => 7, "label" => nil}]}} =
             Write.execute_unsafe(selecto, insert)

    update =
      command!(%{
        operation: :update,
        relation: :typed_writes,
        assignments: [%{field: :quantity, value: {:literal, 9}}],
        metadata: metadata,
        predicate: {:eq, {:field, :id}, {:literal, 1}},
        returning: [:quantity]
      })

    assert {:ok, %Result{affected_rows: 1, rows: [%{"quantity" => 9}]}} =
             Write.execute_unsafe(selecto, update)

    for {id, quantity} <- [{2, 11}, {2, 12}] do
      upsert =
        command!(%{
          operation: :upsert,
          relation: :typed_writes,
          assignments: assignments.(id, quantity, nil),
          metadata:
            Map.merge(metadata, %{
              conflict_target: [:id],
              upsert_update_fields: [:quantity, :label]
            }),
          returning: [:id, :quantity]
        })

      assert {:ok, %Result{affected_rows: 1, rows: [%{"id" => ^id, "quantity" => ^quantity}]}} =
               Write.execute_unsafe(selecto, upsert)
    end

    rollback = %{update | expected_cardinality: {:exactly, 2}}
    assert {:error, %Error{type: :cardinality_mismatch}} = Write.execute_unsafe(selecto, rollback)

    overflow =
      command!(%{
        operation: :insert,
        relation: :typed_writes,
        assignments: assignments.(3, 2_147_483_648, nil),
        metadata: metadata
      })

    assert {:error, _} = Write.execute_unsafe(selecto, overflow)

    assert {:ok, %{rows: [[1, 9, nil], [2, 12, nil]]}} =
             Adapter.execute(
               connection,
               "SELECT id,quantity,label FROM typed_writes ORDER BY id",
               [],
               []
             )
  end

  test "executes flat writes and normalizes cardinality", %{selecto: selecto} do
    insert =
      command!(%{
        operation: :insert,
        relation: :items,
        assignments: [
          %{field: :tenant_id, value: {:context, :tenant_id}},
          %{field: :external_id, value: {:literal, "flat"}},
          %{field: :name, value: {:literal, "First"}}
        ],
        returning: [:id, :tenant_id, :name]
      })

    assert {:ok, %Result{affected_rows: 1, rows: [%{"id" => id, "tenant_id" => 7}]}} =
             Write.execute_unsafe(selecto, insert, context: %{tenant_id: 7})

    update =
      command!(%{
        operation: :update,
        relation: :items,
        assignments: [%{field: :name, value: {:literal, "Updated"}}],
        predicate:
          {:and,
           [
             {:eq, {:field, :id}, {:literal, id}},
             {:eq, {:field, :tenant_id}, {:context, :tenant_id}}
           ]},
        returning: [:id, :name]
      })

    assert {:ok, %Result{affected_rows: 1, rows: [%{"name" => "Updated"}]}} =
             Write.execute_unsafe(selecto, update, context: %{tenant_id: 7})

    upsert =
      command!(%{
        operation: :upsert,
        relation: :items,
        assignments: [
          %{field: :tenant_id, value: {:literal, 7}},
          %{field: :external_id, value: {:literal, "flat"}},
          %{field: :name, value: {:literal, "Upserted"}}
        ],
        metadata: %{conflict_target: [:tenant_id, :external_id], upsert_update_fields: [:name]},
        returning: [:id, :name]
      })

    assert {:ok, %Result{affected_rows: 1, rows: [%{"id" => ^id, "name" => "Upserted"}]}} =
             Write.execute_unsafe(selecto, upsert)

    delete =
      command!(%{
        operation: :delete,
        relation: :items,
        predicate:
          {:and,
           [
             {:eq, {:field, :id}, {:literal, id}},
             {:eq, {:field, :tenant_id}, {:literal, 7}}
           ]},
        returning: [:id]
      })

    assert {:ok, %Result{affected_rows: 1, rows: [%{"id" => ^id}]}} =
             Write.execute_unsafe(selecto, delete)
  end

  test "executes insert and upsert without exposing internal returning rows", %{
    connection: connection,
    selecto: selecto
  } do
    create_integer_write_table(connection)

    insert =
      command!(%{
        operation: :insert,
        relation: :cert_writes,
        assignments: [
          %{field: :id, value: {:literal, 2}},
          %{field: :external_id, value: {:literal, "no-return"}},
          %{field: :name, value: {:literal, "Inserted"}}
        ],
        expected_cardinality: {:exactly, 1},
        returning: :none
      })

    assert {:ok, %Result{affected_rows: 1, rows: []}} = Write.execute_unsafe(selecto, insert)

    upsert =
      command!(%{
        operation: :upsert,
        relation: :cert_writes,
        assignments: [
          %{field: :id, value: {:literal, 99}},
          %{field: :external_id, value: {:literal, "no-return"}},
          %{field: :name, value: {:literal, "Upserted"}}
        ],
        metadata: %{
          conflict_target: [:external_id],
          upsert_update_fields: [:name]
        },
        expected_cardinality: {:exactly, 1},
        returning: :none
      })

    assert {:ok, %Result{affected_rows: 1, rows: []}} = Write.execute_unsafe(selecto, upsert)

    assert rows!(connection, "SELECT name FROM cert_writes WHERE external_id = 'no-return'") == [
             ["Upserted"]
           ]
  end

  test "rolls back a no-return insert when a later batch command misses cardinality", %{
    connection: connection,
    selecto: selecto
  } do
    create_integer_write_table(connection)

    insert =
      command!(%{
        operation: :insert,
        relation: :cert_writes,
        assignments: [
          %{field: :id, value: {:literal, 2}},
          %{field: :external_id, value: {:literal, "batch-first"}},
          %{field: :name, value: {:literal, "First"}}
        ],
        expected_cardinality: {:exactly, 1},
        returning: :none
      })

    missing =
      command!(%{
        operation: :update,
        relation: :cert_writes,
        assignments: [%{field: :name, value: {:literal, "Never"}}],
        predicate: {:eq, {:field, :external_id}, {:literal, "missing"}},
        expected_cardinality: {:exactly, 1},
        returning: :none
      })

    {:ok, batch} = Batch.new([insert, missing])

    assert {:error, %Error{type: :cardinality_mismatch, details: %{actual: 0}}} =
             Write.execute_unsafe(selecto, batch)

    assert rows!(connection, "SELECT COUNT(*) FROM cert_writes WHERE external_id = 'batch-first'") ==
             [[0]]
  end

  test "rolls back a cardinality mismatch", %{connection: connection, selecto: selecto} do
    execute!(
      connection,
      "INSERT INTO items (tenant_id, external_id, name) VALUES (7, 'a', 'A'), (7, 'b', 'B')"
    )

    command =
      command!(%{
        operation: :update,
        relation: :items,
        assignments: [%{field: :name, value: {:literal, "Changed"}}],
        predicate: {:eq, {:field, :tenant_id}, {:literal, 7}},
        expected_cardinality: {:exactly, 1},
        returning: :none
      })

    assert {:error, %Error{type: :cardinality_mismatch, details: %{actual: 2}}} =
             Write.execute_unsafe(selecto, command)

    assert rows!(connection, "SELECT name FROM items ORDER BY external_id") == [["A"], ["B"]]
  end

  test "rolls back a complete batch after a later constraint failure", %{
    connection: connection,
    selecto: selecto
  } do
    first = insert_command("duplicate", "First")
    duplicate = insert_command("duplicate", "Second")
    {:ok, batch} = Batch.new([first, duplicate])

    assert {:error, %Error{type: :native_constraint_violation, details: details}} =
             Write.execute_unsafe(selecto, batch)

    assert %{category: :unique_violation, column: nil} = details
    refute inspect(details) =~ "duplicate"
    assert rows!(connection, "SELECT COUNT(*) FROM items") == [[0]]
  end

  test "executes a generated-key graph atomically through the ordered fallback", %{
    connection: connection,
    selecto: selecto
  } do
    root =
      insert_command("graph", "Graph")
      |> Map.put(:returning, [:id])

    child =
      command!(%{
        operation: :insert,
        relation: :children,
        assignments: [
          %{field: :tenant_id, value: {:literal, 7}},
          %{field: :name, value: {:literal, "Child"}}
        ],
        returning: [:id, :item_id]
      })

    nodes = [
      %Node{
        id: "root",
        path: [],
        relation: :items,
        strategy: :ordered,
        rows: [%Row{id: "root", path: [], command: root}]
      },
      %Node{
        id: "children",
        path: [:children],
        relation: :children,
        strategy: :ordered,
        identity_fields: [:id],
        rows: [
          %Row{
            id: "0",
            path: [:children, 0],
            command: child,
            bindings: [
              %Binding{
                field: :item_id,
                from_node: "root",
                from_row: "root",
                from_field: :id
              }
            ],
            metadata: %{client_identity: "child-1", semantic_operation: :create}
          }
        ]
      }
    ]

    {:ok, graph} = Graph.new(nodes, {"root", "root"}, metadata: %{root_returning: [:id]})

    assert {:ok,
            %Result{
              operation: :graph,
              affected_rows: 2,
              rows: [%{"id" => parent_id}],
              metadata: %{
                node_strategies: %{"root" => :ordered_fallback},
                nested_outcomes: [
                  %{path: [:children, 0], operation: :create, identity: %{"id" => child_id}}
                ],
                identity_mappings: [
                  %{client_identity: "child-1", identity: %{"id" => mapped_child_id}}
                ]
              }
            }} = Write.execute_unsafe(selecto, graph)

    assert mapped_child_id == child_id
    assert rows!(connection, "SELECT item_id, name FROM children") == [[parent_id, "Child"]]
  end

  test "foreign-key source guards fail before inserting", %{
    connection: connection,
    selecto: selecto
  } do
    guarded =
      command!(%{
        operation: :insert,
        relation: :children,
        assignments: [
          %{field: :tenant_id, value: {:literal, 7}},
          %{field: :item_id, value: {:literal, 999}},
          %{field: :name, value: {:literal, "Orphan"}}
        ],
        metadata: %{
          foreign_key_guards: [
            %{field: :item_id, relation: :items, target_field: :id}
          ]
        },
        returning: [:id]
      })

    assert {:error, %Error{type: :cardinality_mismatch, details: %{actual: 0}}} =
             Write.execute_unsafe(selecto, guarded)

    assert rows!(connection, "SELECT COUNT(*) FROM children") == [[0]]
  end

  defp insert_command(external_id, name) do
    command!(%{
      operation: :insert,
      relation: :items,
      assignments: [
        %{field: :tenant_id, value: {:literal, 7}},
        %{field: :external_id, value: {:literal, external_id}},
        %{field: :name, value: {:literal, name}}
      ],
      returning: [:id]
    })
  end

  defp command!(attrs) do
    {:ok, command} = Command.new(attrs)
    command
  end

  defp execute!(connection, sql, params \\ []) do
    assert {:ok, _result} = Adapter.execute(connection, sql, params, [])
  end

  defp create_integer_write_table(connection) do
    execute!(
      connection,
      "CREATE TABLE cert_writes (id INTEGER PRIMARY KEY, external_id VARCHAR NOT NULL UNIQUE, name VARCHAR NOT NULL)"
    )
  end

  defp rows!(connection, sql, params \\ []) do
    assert {:ok, %{rows: rows}} = Adapter.execute(connection, sql, params, [])
    rows
  end
end
