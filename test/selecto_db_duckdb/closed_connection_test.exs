defmodule SelectoDBDuckDB.ClosedConnectionTest do
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.Adapter

  setup do
    {:ok, conn} = Adapter.connect(database: ":memory:")

    domain = %{
      name: "items",
      source: %{
        source_table: "items",
        primary_key: :id,
        fields: [:id],
        columns: %{id: %{type: :integer}},
        associations: %{}
      },
      schemas: %{},
      joins: %{}
    }

    {:ok, _} = Adapter.execute(conn, "CREATE TABLE items (id INTEGER)", [], [])

    query =
      domain
      |> Selecto.configure!(conn, adapter: Adapter, validate: false)
      |> Selecto.select(["id"])

    %{conn: conn, query: query}
  end

  test "every call on a closed connection answers a connection error", %{conn: conn, query: query} do
    assert {:ok, {[], _, _}} = Selecto.execute(query)
    {:ok, stream, _columns} = Adapter.stream(conn, "SELECT 1", [], [])
    :ok = Adapter.disconnect(conn)

    assert {:error, %Selecto.Error{type: :connection_error}} = Selecto.execute(query)

    for sql <- ["SELECT 1", "INSERT INTO items VALUES (1)"] do
      assert {:error, %Selecto.Error{type: :connection_error} = error} =
               Adapter.execute(conn, sql, [], [])

      assert %Selecto.Error{type: :connection_error} = Adapter.normalize_error(error)
    end

    assert {:error, _reason} = Adapter.validate_connection(conn)
    assert %{status: :disconnected} = Adapter.connection_info(conn)

    assert {:error, %Selecto.Error{type: :connection_error}} =
             Adapter.transaction(conn, fn _ -> {:ok, 1} end)

    assert {:error, %Selecto.Error{type: :connection_error}} =
             Adapter.stream(conn, "SELECT 1", [], [])

    assert_raise Selecto.Error, fn -> Enum.to_list(stream) end
  end

  test "a statement that fails is no connection error", %{conn: conn} do
    assert {:error, _reason} = Adapter.execute(conn, "SELECT missing", [], [])
    assert {:ok, %{rows: [[1]]}} = Adapter.execute(conn, "SELECT 1", [], [])
  end
end
