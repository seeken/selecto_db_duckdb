defmodule SelectoDBDuckDB.Driver do
  @moduledoc false

  # One statement on Duckdbex, fetched whole: `{:ok, %{rows, columns,
  # num_rows}}` with the driver's values, or `{:error, reason}`.

  def query(connection, sql, params) do
    with {:ok, result_ref} <- Duckdbex.query(connection, sql, params) do
      fetch(result_ref)
    end
  end

  defp fetch(result_ref) do
    columns_result = Duckdbex.columns(result_ref)
    rows_result = Duckdbex.fetch_all(result_ref)
    :ok = Duckdbex.release(result_ref)

    with columns when is_list(columns) <- columns_result,
         rows when is_list(rows) <- rows_result do
      columns = Enum.map(columns, &to_string/1)
      {:ok, %{rows: rows, columns: columns, num_rows: mutation_count(columns, rows)}}
    else
      {:error, reason} -> {:error, reason}
      other -> {:error, {:unexpected_duckdb_result, other}}
    end
  end

  defp mutation_count(["Count"], [[count]]) when is_integer(count), do: count

  defp mutation_count(["Count"], [[{upper, lower}]])
       when is_integer(upper) and is_integer(lower),
       do: Duckdbex.hugeint_to_integer({upper, lower})

  defp mutation_count(["Count"], []), do: 0
  defp mutation_count(_columns, rows), do: length(rows)
end
