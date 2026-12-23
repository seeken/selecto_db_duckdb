defmodule SelectoDBDuckDB.TimeValueTest do
  @moduledoc """
  Dates and times are Elixir values, whatever form the driver gives them.
  """
  use ExUnit.Case, async: true

  alias Selecto.Write.Command
  alias SelectoDBDuckDB.Adapter

  @values [
    {"DATE", "DATE '2026-12-07'", ~D[2026-12-07]},
    {"DATE", "DATE '0044-03-15 (BC)'", ~D[-0043-03-15]},
    {"TIME", "TIME '01:02:03.000456'", ~T[01:02:03.000456]},
    {"TIMESTAMP", "TIMESTAMP '2026-12-07 10:11:12.0005'", ~N[2026-12-07 10:11:12.000500]},
    {"TIMESTAMP", "TIMESTAMP '1960-01-01 00:00:00.5'", ~N[1960-01-01 00:00:00.500000]},
    {"TIMESTAMP_S", "TIMESTAMP_S '2026-12-07 10:11:12'", ~N[2026-12-07 10:11:12.000000]},
    {"TIMESTAMP_MS", "TIMESTAMP_MS '2026-12-07 10:11:12.5'", ~N[2026-12-07 10:11:12.500000]},
    {"TIMESTAMP_NS", "TIMESTAMP_NS '2026-12-07 10:11:12.123456789'",
     ~N[2026-12-07 10:11:12.123456]},
    {"TIMESTAMPTZ", "TIMESTAMPTZ '2026-12-07 10:11:12.5+02'", ~U[2026-12-07 08:11:12.500000Z]},
    {"DATE[]", "[DATE '2026-12-07', NULL]", [~D[2026-12-07], nil]},
    {"STRUCT(d DATE, n INTEGER)", "{'d': DATE '2026-12-07', 'n': 1}",
     %{"d" => ~D[2026-12-07], "n" => 1}},
    {"MAP(DATE, TIME)", "MAP {DATE '2026-12-07': TIME '01:02:03'}",
     [{~D[2026-12-07], ~T[01:02:03.000000]}]},
    {"UNION(n INTEGER, d DATE)", "union_value(d := DATE '2026-12-07')", {"d", ~D[2026-12-07]}},
    {"DATE", "NULL", nil}
  ]

  setup do
    {:ok, connection} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(connection) end)
    %{connection: connection}
  end

  test "in reads and streams", %{connection: connection} do
    for {type, sql, value} <- @values do
      query = "SELECT CAST(#{sql} AS #{type}) AS v, 21474836.48::DECIMAL(12,2) AS amount"
      row = [value, Decimal.new("21474836.48")]

      assert {:ok, %{rows: [^row]}} = Adapter.execute(connection, query, [], [])
      assert {:ok, stream, ["v", "amount"]} = Adapter.stream(connection, query, [], [])
      assert Enum.to_list(stream) == [row]
    end
  end

  test "in the rows that a write returns", %{connection: connection} do
    for {type, sql, value} <- @values, returning <- [["v"], :all] do
      run(connection, "CREATE OR REPLACE TABLE events (id INTEGER PRIMARY KEY, v #{type})")
      run(connection, "INSERT INTO events VALUES (1, #{sql})")

      {:ok, delete} =
        Command.new(%{
          operation: :delete,
          relation: "events",
          predicate: {:eq, {:field, "id"}, {:literal, 1}},
          returning: returning
        })

      assert {:ok, %{rows: [%{"v" => ^value}]}} =
               Adapter.execute_write_unsafe(connection, delete, [])
    end
  end

  test "a time that Elixir has no value for fails the read", %{connection: connection} do
    query = "SELECT TIME '24:00:00' AS v"

    assert {:error, %Selecto.Error{details: %{reason: :unreadable_driver_value}}} =
             Adapter.execute(connection, query, [], [])

    assert {:ok, stream, ["v"]} = Adapter.stream(connection, query, [], [])
    assert_raise Selecto.Error, fn -> Enum.to_list(stream) end
  end

  defp run(connection, sql), do: {:ok, _} = Adapter.execute(connection, sql, [], [])
end
