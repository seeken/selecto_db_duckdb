defmodule SelectoDBDuckDB.RowStream do
  @moduledoc false

  # A lazy read over Duckdbex result chunks.
  #
  # `open/4` plans the query (SelectoDBDuckDB.DecimalRead) without running
  # it, so a query DuckDB cannot bind fails before a stream exists, and
  # reports the result's column names. Each enumeration runs the planned
  # statement once and fetches it one DuckDB data chunk (up to 2 048 rows) at
  # a time with `Duckdbex.fetch_chunk/1`, decoding each chunk's DECIMALs by
  # the planned column types. The result is released when the enumeration
  # ends, halts early or raises.
  #
  # Duckdbex 0.3.21 executes a prepared statement into a materialized result,
  # so DuckDB holds the whole result in native memory while it is read; only
  # the Elixir terms are built chunk by chunk.

  alias SelectoDBDuckDB.{Adapter, DecimalRead, Driver}

  def open(connection, query, params, _opts) do
    case DecimalRead.plan(query, params, &Driver.query(connection, &1, &2)) do
      {:ok, %DecimalRead{kind: :read} = plan} ->
        {:ok, rows(connection, plan, params), plan.columns}

      {:ok, %DecimalRead{kind: :unknown, reason: reason}} ->
        {:error, reason}

      {:ok, %DecimalRead{kind: :statement}} ->
        {:error,
         Selecto.Error.validation_error("DuckDB streams read queries only", %{
           adapter: :duckdb,
           unsupported_feature: :stream_statement
         })}

      {:error, _reason} = error ->
        error
    end
  end

  defp rows(connection, plan, params) do
    Stream.resource(
      fn -> start(connection, plan, params) end,
      fn result -> next(result, plan) end,
      &Duckdbex.release/1
    )
  end

  defp start(connection, plan, params) do
    case Duckdbex.query(connection, plan.sql, params) do
      {:ok, result} ->
        case Duckdbex.columns(result) do
          columns when is_list(columns) and length(columns) == length(plan.decoders) ->
            result

          _other ->
            Duckdbex.release(result)
            raise_refusal(DecimalRead.refusal(:result_changed))
        end

      {:error, reason} ->
        case DecimalRead.error(reason) do
          {:error, %Selecto.Error{}} = refusal -> raise_refusal(refusal)
          {:error, reason} -> Selecto.Error.raise_stream_failure!(Adapter, reason)
        end
    end
  end

  defp next(result, plan) do
    case Duckdbex.fetch_chunk(result) do
      [] ->
        {:halt, result}

      rows when is_list(rows) ->
        case DecimalRead.decode_rows(rows, plan) do
          {:ok, rows} -> {rows, result}
          {:error, _error} = refusal -> raise_refusal(refusal)
        end

      {:error, reason} ->
        Selecto.Error.raise_stream_failure!(Adapter, reason)
    end
  end

  @spec raise_refusal({:error, Selecto.Error.t()}) :: no_return()
  defp raise_refusal({:error, %Selecto.Error{} = error}), do: raise(error)
end
