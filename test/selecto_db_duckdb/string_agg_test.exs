defmodule SelectoDBDuckDB.StringAggTest do
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.Adapter

  setup do
    {:ok, connection} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(connection) end)

    for statement <- [
          "CREATE TABLE posts(id INTEGER PRIMARY KEY)",
          "CREATE TABLE tags(id INTEGER PRIMARY KEY, post_id INTEGER, name VARCHAR, rank INTEGER)",
          "INSERT INTO posts VALUES (1), (2), (3)",
          "INSERT INTO tags VALUES (1, 1, 'red', 1), (2, 1, 'blue', NULL), (3, 2, 'blue', 2)"
        ],
        do: {:ok, _} = Adapter.execute(connection, statement, [], [])

    %{query: Selecto.configure!(domain(), connection, adapter: Adapter)}
  end

  test "the delimiter joins the values as it is written", %{query: query} do
    for delimiter <- ["|", "'", "\\", "\\'", " → ", "?", "$1", ""],
        options <- [[order_by: "tags.name"], [order_by: "tags.name", distinct: true]] do
      assert rows(query, {:string_agg, "tags.name", delimiter, options}) ==
               [[1, "blue" <> delimiter <> "red"], [2, "blue"], [3, nil]]
    end
  end

  test "a missing value sorts as the largest one, as in PostgreSQL", %{query: query} do
    for {direction, list} <- [asc: "red,blue", desc: "blue,red"] do
      selector = {:string_agg, "tags.name", ",", order_by: [{"tags.rank", direction}]}
      assert [[1, ^list] | _] = rows(query, selector)
    end
  end

  test "a filter beside it keeps its own parameter", %{query: query} do
    query = Selecto.filter(query, {"tags.name", "red"})
    assert rows(query, {:string_agg, "tags.name", "'; "}) == [[1, "red"]]
  end

  test "values of another type join as text", %{query: query} do
    selector = {:string_agg, "tags.id", "-", order_by: [{"tags.id", :desc}]}
    assert rows(query, selector) == [[1, "2-1"], [2, "3"], [3, nil]]
  end

  test "a delimiter that SQL text cannot hold is refused", %{query: query} do
    for delimiter <- ["\0", <<255>>] do
      query = Selecto.select(query, [{:string_agg, "tags.name", delimiter}])
      assert {:error, %Selecto.Error{}} = Selecto.execute(query)
    end
  end

  defp rows(query, selector) do
    query =
      query
      |> Selecto.select(["id", selector])
      |> Selecto.group_by(["id"])
      |> Selecto.order_by(["id"])

    assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
    rows
  end

  defp domain do
    tags = %{
      queryable: :tags,
      field: :tags,
      cardinality: :many,
      owner_key: :id,
      related_key: :post_id
    }

    columns = %{
      id: %{type: :integer},
      post_id: %{type: :integer},
      name: %{type: :string},
      rank: %{type: :integer}
    }

    %{
      name: "posts",
      source: relation("posts", %{id: %{type: :integer}}, %{tags: tags}),
      schemas: %{tags: relation("tags", columns, %{})},
      joins: %{tags: %{type: :left}}
    }
  end

  defp relation(table, columns, associations) do
    %{
      source_table: table,
      primary_key: :id,
      fields: Map.keys(columns),
      columns: columns,
      associations: associations,
      redact_fields: []
    }
  end
end
