defmodule SelectoDBDuckDB.DecimalRead do
  @moduledoc false

  # Exact DECIMAL reads.
  #
  # Duckdbex 0.3.21 returns a DECIMAL of width 10 to 18 with only the low 32
  # bits of its unscaled integer (DecimalReturning). Widths 1-9 and 19-38
  # are exact. Every read query is planned before it runs:
  #
  # 1. `DESCRIBE <query>` binds the query, with its parameters, without
  #    running it, and reports each result column's name and type.
  # 2. When no column type holds a DECIMAL of width 10 to 18, a date or a
  #    timestamp, the query runs unchanged.
  # 3. Otherwise it runs inside a projection that casts each such column to
  #    the same type with those DECIMALs widened to width 38 (inside LIST,
  #    ARRAY, STRUCT, MAP and UNION types too) and keeps the column's name:
  #
  #      SELECT "1" AS "id", CAST("2" AS DECIMAL(38,2)) AS "amount"
  #      FROM (<query>) AS __selecto_read("1", "2")
  #
  #    The cast is exact; DuckDB keeps the inner query's row order.
  #
  # The same projection fails the query for an infinite date or time, which the
  # driver cannot return (TypeText.infinity_error/0).
  #
  # Every DECIMAL value is then returned as a Decimal with the type's scale,
  # every 128-bit integer as an integer and every date and time as its Elixir
  # value (SelectoDBDuckDB.TimeValue), decided by the column's type, never by a
  # value's shape. Statements other
  # than queries (DDL, DML with or without RETURNING, PRAGMA, ...) run
  # unchanged; DESCRIBE refusing a WITH statement's text marks it as one.

  alias SelectoDBDuckDB.{SQLText, TimeValue, TypeText}

  defstruct kind: :read, sql: nil, columns: [], decoders: [], decode?: false, reason: nil

  @two_64 18_446_744_073_709_551_616

  @doc """
  Plans `sql`. `run` runs a statement on the driver as given and returns
  `{:ok, %{rows: rows, columns: columns}}` or `{:error, reason}`.

  Returns `{:ok, plan}`, where `plan.kind` is `:read` (types known),
  `:statement` (not a query: run unchanged, values as the driver gives
  them) or `:unknown` (a query DESCRIBE could not bind: run unchanged and
  checked by `finish/2`; `plan.reason` is DESCRIBE's error), or
  `{:error, reason}`.
  """
  def plan(sql, params, run) when is_binary(sql) do
    case SQLText.read_body(sql) do
      :other ->
        {:ok, %__MODULE__{kind: :statement, sql: sql}}

      {:read, body} ->
        case run.("DESCRIBE " <> body, params) do
          {:ok, %{rows: rows}} when is_list(rows) and rows != [] ->
            from_description(sql, body, rows)

          {:error, "Parser Error" <> _} ->
            {:ok, %__MODULE__{kind: :statement, sql: sql}}

          {:error, reason} ->
            {:ok, %__MODULE__{kind: :unknown, sql: sql, reason: reason}}

          _other ->
            {:ok, %__MODULE__{kind: :unknown, sql: sql, reason: :no_description}}
        end
    end
  end

  defp from_description(sql, body, rows) do
    described =
      Enum.map(rows, fn
        [name, type | _] when is_binary(name) and is_binary(type) -> {name, type}
        _row -> :error
      end)

    if Enum.member?(described, :error) do
      refusal(:unexpected_description)
    else
      with {:ok, columns} <- classify_columns(described) do
        names = Enum.map(columns, & &1.name)
        decoders = Enum.map(columns, & &1.decoder)
        decode? = Enum.any?(decoders)

        if Enum.any?(columns, &(&1.widened || &1.infinite)) do
          {:ok,
           %__MODULE__{
             kind: :read,
             sql: wrapped(body, columns),
             columns: names,
             decoders: decoders,
             decode?: decode?
           }}
        else
          {:ok,
           %__MODULE__{
             kind: :read,
             sql: sql,
             columns: names,
             decoders: decoders,
             decode?: decode?
           }}
        end
      end
    end
  end

  # Each column: its name, the type it is read as (`widened`, nil when the
  # described type is read as it is), the tree that decodes its values (nil
  # when the driver's are right) and how to test for an infinite date or time.
  defp classify_columns(described) do
    Enum.reduce_while(described, {:ok, []}, fn {name, text}, {:ok, acc} ->
      case classify(text) do
        {:ok, column} ->
          {:cont, {:ok, [Map.put(column, :name, name) | acc]}}

        {:error, _reason} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, columns} -> {:ok, Enum.reverse(columns)}
      error -> error
    end
  end

  defp classify(text) do
    case TypeText.parse(text) do
      {:ok, type} ->
        widened = TypeText.widen(type)
        rendered = if TypeText.narrow?(type), do: TypeText.render(widened)

        cond do
          # A DECIMAL of width 10-18 the tree does not reach (inside a type
          # this parser keeps as text) cannot be widened.
          TypeText.mentions_narrow?(rendered || text) ->
            refusal(:unparsed_type)

          true ->
            decode? =
              TypeText.decimal?(widened) or TypeText.time?(widened) or TypeText.huge?(widened)

            {:ok,
             %{
               widened: rendered,
               decoder: if(decode?, do: widened),
               infinite: if(TypeText.time?(type), do: &TypeText.infinite(type, &1))
             }}
        end

      :error ->
        if TypeText.mentions_narrow?(text) do
          refusal(:unparsed_type)
        else
          infinite = if text =~ ~r/DATE|TIMESTAMP/, do: &unparsed_infinite/1
          {:ok, %{widened: nil, decoder: nil, infinite: infinite}}
        end
    end
  end

  defp unparsed_infinite(value), do: TypeText.infinite_text("typeof(#{value})", value)

  defp wrapped(body, columns) do
    positions = Enum.map(1..length(columns), &quote_name(Integer.to_string(&1)))

    projection =
      columns
      |> Enum.zip(positions)
      |> Enum.map_join(", ", fn {column, position} ->
        value =
          if column.widened, do: "CAST(#{position} AS #{column.widened})", else: position

        value =
          case column.infinite && column.infinite.(position) do
            nil -> value
            test -> "CASE WHEN #{test} THEN #{TypeText.infinity_error()} ELSE #{value} END"
          end

        value <> " AS " <> quote_name(column.name)
      end)

    # Newlines keep a trailing line comment in the query from swallowing
    # the closing parenthesis.
    "SELECT " <>
      projection <>
      " FROM (\n" <> body <> "\n) AS __selecto_read(" <> Enum.join(positions, ", ") <> ")"
  end

  defp quote_name(name), do: "\"" <> String.replace(name, "\"", "\"\"") <> "\""

  @doc """
  The driver's result of `plan.sql`, with every DECIMAL of a known type
  rebuilt as a Decimal. A result of an `:unknown` plan holding a value shaped
  like a DECIMAL of width 10 to 18 is refused: its type cannot be checked.
  """
  def finish(%{rows: rows, columns: columns} = result, %__MODULE__{kind: :read} = plan) do
    cond do
      length(columns) != length(plan.decoders) ->
        refusal(:result_changed)

      not plan.decode? ->
        {:ok, %{result | columns: plan.columns}}

      true ->
        with {:ok, rows} <- decode_rows(rows, plan) do
          {:ok, %{result | rows: rows, columns: plan.columns}}
        end
    end
  end

  def finish(%{rows: rows} = result, %__MODULE__{kind: :unknown}) do
    if Enum.any?(rows, &suspect?/1), do: refusal(:unknown_type), else: {:ok, result}
  end

  def finish(result, %__MODULE__{kind: :statement}), do: {:ok, result}

  @doc "DuckDB's error of a planned statement, or the refusal that the plan put into it."
  def error(reason) do
    if TypeText.infinity_error?(reason), do: refusal(:infinite_time), else: {:error, reason}
  end

  @doc "Decodes a chunk of rows of a `:read` plan."
  def decode_rows(rows, %__MODULE__{decode?: false}), do: {:ok, rows}

  def decode_rows(rows, %__MODULE__{decoders: decoders}) do
    Enum.reduce_while(rows, {:ok, []}, fn row, {:ok, acc} ->
      case decode_row(row, decoders, []) do
        {:ok, row} -> {:cont, {:ok, [row | acc]}}
        :error -> {:halt, refusal(:value_mismatch)}
      end
    end)
    |> case do
      {:ok, rows} -> {:ok, Enum.reverse(rows)}
      error -> error
    end
  end

  defp decode_row([], [], acc), do: {:ok, Enum.reverse(acc)}

  defp decode_row([value | values], [nil | decoders], acc),
    do: decode_row(values, decoders, [value | acc])

  defp decode_row([value | values], [type | decoders], acc) do
    case decode(value, type) do
      {:ok, value} -> decode_row(values, decoders, [value | acc])
      :error -> :error
    end
  end

  defp decode_row(_values, _decoders, _acc), do: :error

  @doc false
  def decode(nil, _type), do: {:ok, nil}

  # A returned value that DecimalReturning rebuilt.
  def decode(%Decimal{} = value, {:decimal, _width, _scale}), do: {:ok, value}
  def decode(value, {:decimal, width, scale}), do: decimal(value, width, scale)

  # Unlike a DECIMAL's, the upper half of a HUGEINT comes first.
  def decode({upper, lower}, {:other, text})
      when text in ["HUGEINT", "UHUGEINT"] and is_integer(upper) and is_integer(lower),
      do: {:ok, upper * @two_64 + lower}

  def decode(_value, {:other, text}) when text in ["HUGEINT", "UHUGEINT"], do: :error

  def decode(value, {:other, text}),
    do: if(TimeValue.time_type?(text), do: TimeValue.decode(value, text), else: {:ok, value})

  def decode(values, {:list, type}) when is_list(values), do: decode_list(values, type, [])

  def decode(values, {:array, type, _size}) when is_list(values),
    do: decode_list(values, type, [])

  def decode(value, {:struct, fields}) when is_map(value) and map_size(value) == length(fields) do
    Enum.reduce_while(fields, {:ok, %{}}, fn {name, type}, {:ok, acc} ->
      with {:ok, field} <- Map.fetch(value, name),
           {:ok, field} <- decode(field, type) do
        {:cont, {:ok, Map.put(acc, name, field)}}
      else
        _ -> {:halt, :error}
      end
    end)
  end

  def decode(entries, {:map, key_type, value_type}) when is_list(entries) do
    Enum.reduce_while(entries, {:ok, []}, fn
      {key, item}, {:ok, acc} ->
        with {:ok, key} <- decode(key, key_type),
             {:ok, item} <- decode(item, value_type) do
          {:cont, {:ok, [{key, item} | acc]}}
        else
          _ -> {:halt, :error}
        end

      _entry, _acc ->
        {:halt, :error}
    end)
    |> case do
      {:ok, entries} -> {:ok, Enum.reverse(entries)}
      :error -> :error
    end
  end

  def decode({tag, value}, {:union, members}) when is_binary(tag) do
    with {^tag, type} <- List.keyfind(members, tag, 0),
         {:ok, value} <- decode(value, type) do
      {:ok, {tag, value}}
    else
      _ -> :error
    end
  end

  def decode(_value, _type), do: :error

  defp decode_list([], _type, acc), do: {:ok, Enum.reverse(acc)}

  defp decode_list([value | values], type, acc) do
    case decode(value, type) do
      {:ok, value} -> decode_list(values, type, [value | acc])
      :error -> :error
    end
  end

  # The driver's DECIMAL of a known type: `{unscaled, width, scale}` for
  # widths 1-9 and `{{lower, upper}, width, scale}` (a 128-bit integer) for
  # widths 19-38. Widths 10-18 are never read: plan/3 widens them.
  defp decimal({unscaled, width, scale}, width, scale)
       when is_integer(unscaled) and width in 1..9,
       do: {:ok, to_decimal(unscaled, scale)}

  defp decimal({{lower, upper}, width, scale}, width, scale)
       when is_integer(lower) and lower >= 0 and lower < @two_64 and is_integer(upper) and
              width in 19..38 do
    unscaled = upper * @two_64 + lower

    if abs(unscaled) < Integer.pow(10, width),
      do: {:ok, to_decimal(unscaled, scale)},
      else: :error
  end

  defp decimal(_value, _width, _scale), do: :error

  defp to_decimal(unscaled, scale) when unscaled < 0, do: Decimal.new(-1, -unscaled, -scale)
  defp to_decimal(unscaled, scale), do: Decimal.new(1, unscaled, -scale)

  # A value that could be a DECIMAL of width 10 to 18 (which a DATE in
  # October to December, among others, also looks like).
  defp suspect?({unscaled, width, scale})
       when is_integer(unscaled) and is_integer(width) and width in 10..18 and is_integer(scale),
       do: true

  defp suspect?(value) when is_list(value), do: Enum.any?(value, &suspect?/1)
  defp suspect?(value) when is_map(value), do: Enum.any?(value, fn {_k, v} -> suspect?(v) end)

  defp suspect?(value) when is_tuple(value),
    do: value |> Tuple.to_list() |> Enum.any?(&suspect?/1)

  defp suspect?(_value), do: false

  @doc false
  def refusal(:value_mismatch) do
    {:error,
     Selecto.Error.query_error(
       "DuckDB returned a value that its column's type has no Elixir value for",
       nil,
       [],
       %{adapter: :duckdb, reason: :unreadable_driver_value, detail: :value_mismatch}
     )}
  end

  def refusal(:infinite_time) do
    {:error,
     Selecto.Error.query_error(
       "DuckDB has an infinite date or time in this result, which Elixir has no value for",
       nil,
       [],
       %{adapter: :duckdb, reason: :unreadable_driver_value, detail: :infinite_time}
     )}
  end

  def refusal(reason) do
    {:error,
     Selecto.Error.query_error(
       "DuckDB driver cannot read this DECIMAL (width 10 to 18) exactly",
       nil,
       [],
       %{adapter: :duckdb, reason: :inexact_driver_decimal, detail: reason}
     )}
  end
end
