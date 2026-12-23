defmodule SelectoDBDuckDB.Dialect do
  @moduledoc false

  @behaviour Selecto.DB.Dialect

  alias Selecto.Dialect.Collection.Operation, as: CollectionOperation
  alias Selecto.Dialect.DateTime.Operation, as: DateTimeOperation
  alias Selecto.Dialect.Json.KeyExists
  alias Selecto.Dialect.Json.Operation, as: JsonOperation
  alias Selecto.Dialect.Predicate.Comparison

  @impl true
  def render_datetime_operation(%DateTimeOperation{operation: :format} = operation, _selecto) do
    if temporal_conversion_requested?(operation.options) do
      unsupported_datetime(operation)
    else
      {:ok,
       SelectoDBDuckDB.Adapter.format_datetime(
         operation.expression,
         Map.fetch!(operation.options, :format)
       )}
    end
  end

  # DATE_TRUNC of a DATE may return a DATE, so wall-clock values are cast.
  def render_datetime_operation(%DateTimeOperation{operation: :truncate} = operation, _selecto) do
    truncated = ["DATE_TRUNC('", Atom.to_string(operation.part), "', ", operation.expression, ")"]

    cond do
      temporal_conversion_requested?(operation.options) ->
        unsupported_datetime(operation)

      Map.get(operation.options, :source_type) in [:date, :naive_datetime, :timestamp] ->
        {:ok, ["CAST(", truncated, " AS TIMESTAMP)"]}

      true ->
        {:ok, truncated}
    end
  end

  def render_datetime_operation(%DateTimeOperation{} = operation, _selecto),
    do: unsupported_datetime(operation)

  # DuckDB wants a constant delimiter, not a parameter.
  @impl true
  def render_collection_operation(%CollectionOperation{operation: :string_agg} = fragment, _) do
    delimiter = Map.get(fragment.options, :delimiter, ",")

    if is_binary(delimiter) and String.valid?(delimiter) and not String.contains?(delimiter, "\0") do
      distinct = if fragment.distinct, do: "DISTINCT ", else: ""
      literal = ["'", String.replace(delimiter, "'", "''"), "'"]
      ordering = aggregate_order(fragment.order_by)
      {:ok, ["STRING_AGG(", distinct, fragment.column, ", ", literal, ordering, ")"]}
    else
      unsupported_collection(:string_agg_delimiter)
    end
  end

  def render_collection_operation(%CollectionOperation{operation: operation}, _selecto),
    do: unsupported_collection(operation)

  # Path existence is the only JSON operation here; a JSON Pointer names object
  # keys and array elements alike.
  @impl true
  def render_json_key_exists(%KeyExists{path: [_segment | _rest] = path} = fragment, _selecto) do
    column = json_column(fragment)

    if Enum.any?(path, &padded_index?/1),
      do: {:ok, [Enum.reduce(path, column, &json_step/2), " IS NOT NULL"]},
      else: {:ok, ["json_exists(", column, ", ", pointer(path), ")"]}
  end

  def render_json_key_exists(%KeyExists{}, _selecto),
    do: {:error, Selecto.Error.validation_error("a JSON path needs at least one segment", %{})}

  @impl true
  def render_json_operation(%JsonOperation{operation: :json_path_exists} = operation, selecto) do
    # `$.a[0]`, `$[0]` and `a` alike.
    path =
      operation.path
      |> String.replace(~r/\A\$(?=[.\[]|\z)/, "")
      |> String.split(~r/[\.\[\]]/, trim: true)

    # A pointer would look for a key of that name.
    if segment = Enum.find(path, &(&1 =~ ~r/\A(\*|-[0-9]+)\z/)),
      do: raise(ArgumentError, "invalid JSON path segment: #{inspect(segment)}")

    render_json_key_exists(
      %KeyExists{column: operation.column, path: path, table_alias: operation.table_alias},
      selecto
    )
  end

  def render_json_operation(%JsonOperation{} = operation, _selecto) do
    {:error,
     Selecto.Error.validation_error("DuckDB does not support this JSON operation", %{
       operation: operation.operation,
       unsupported_feature: :json_operation
     })}
  end

  defp json_column(%KeyExists{column: column, table_alias: nil}), do: quoted(column)

  defp json_column(%KeyExists{column: column, table_alias: table_alias}),
    do: [quoted(table_alias), ".", quoted(column)]

  defp quoted(name), do: SelectoDBDuckDB.Adapter.quote_identifier(to_string(name))

  # A pointer has no array index with a leading zero, so `01` is looked up step by
  # step: in an array it is the element 1, in an object the key.
  defp padded_index?(segment), do: to_string(segment) =~ ~r/\A0[0-9]{1,8}\z/

  defp json_step(segment, document) do
    if padded_index?(segment) do
      index = segment |> to_string() |> String.to_integer()

      [
        ["(SELECT CASE json_type(step.value) WHEN 'ARRAY' THEN json_extract(step.value, "],
        [pointer([index]), ") ELSE json_extract(step.value, ", pointer([segment]), ") END"],
        [" FROM (SELECT ", document, " AS value) AS step)"]
      ]
    else
      ["json_extract(", document, ", ", pointer([segment]), ")"]
    end
  end

  defp pointer(path) do
    pointer = path |> Enum.map_join(&("/" <> pointer_segment(&1))) |> String.replace("'", "''")
    ["'", pointer, "'"]
  end

  defp pointer_segment(segment),
    do: segment |> to_string() |> String.replace("~", "~0") |> String.replace("/", "~1")

  @impl true
  def render_comparison(%Comparison{} = comparison, _selecto) do
    operator = if comparison.operation == :case_insensitive_not_like, do: "NOT LIKE", else: "LIKE"
    {:ok, ["LOWER(", comparison.left, ") ", operator, " LOWER(", comparison.right, ")"]}
  end

  @computed_casts %{
    "string" => "VARCHAR",
    "integer" => "BIGINT",
    "decimal" => "DECIMAL(38, 10)",
    "boolean" => "BOOLEAN",
    "date" => "DATE",
    "utc_datetime" => "TIMESTAMPTZ"
  }

  # Governed computed values: the canonical casts and days_between. Other
  # computed-value fragments (json_text) stay unsupported.
  @impl true
  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :local_clock,
          expression: value,
          path: [zone]
        },
        _query
      ),
      do: {:ok, ["(", value, " AT TIME ZONE ", zone, ")"]}

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :date_anchor,
          expression: today,
          path: [kind, months, days]
        },
        _query
      )
      when kind in [:today, :week, :month, :quarter, :year] and is_integer(months) and
             is_integer(days) do
    value =
      if kind == :today,
        do: today,
        else: ["CAST(DATE_TRUNC('", Atom.to_string(kind), "', ", today, ") AS DATE)"]

    value =
      if months == 0,
        do: value,
        else: ["CAST(", value, " + INTERVAL '", Integer.to_string(months), " months' AS DATE)"]

    value =
      if days == 0,
        do: value,
        else: ["CAST(", value, " + INTERVAL '", Integer.to_string(days), " days' AS DATE)"]

    {:ok, value}
  end

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :calendar_bound,
          expression: value,
          type: type,
          path: zones
        },
        _query
      ) do
    instant =
      case zones do
        [] -> ["CAST(", value, " AS TIMESTAMPTZ)"]
        [zone] -> ["(CAST(", value, " AS TIMESTAMP) AT TIME ZONE ", zone, ")"]
      end

    sql =
      case type do
        "date" -> ["CAST(", value, " AS DATE)"]
        "datetime" -> ["CAST(", value, " AS TIMESTAMP)"]
        "naive_utc" -> ["(", instant, " AT TIME ZONE 'UTC')"]
        "epoch_seconds" -> ["CAST(EXTRACT(EPOCH FROM ", instant, ") AS BIGINT)"]
        "epoch_ms" -> ["CAST(EXTRACT(EPOCH FROM ", instant, ") * 1000 AS BIGINT)"]
        "instant" -> instant
      end

    {:ok, sql}
  end

  def render_computed_value(
        %{__struct__: Selecto.Dialect.ComputedValue, operation: :month_day, expression: value},
        _query
      ),
      do: {:ok, ["(EXTRACT(MONTH FROM ", value, ") * 100 + EXTRACT(DAY FROM ", value, "))"]}

  def render_computed_value(
        %{__struct__: Selecto.Dialect.ComputedValue, operation: :read_clock, expression: value},
        _query
      ),
      do: {:ok, ["CAST(", value, " AS TIMESTAMP)"]}

  # Keep DATE parameter metadata when a surrounding calendar operation casts
  # it to TIMESTAMP; DuckDB can otherwise optimize the bind away before Duckdbex.
  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :period_bound,
          expression: value,
          type: "date"
        },
        _query
      ),
      do: {:ok, ["(SELECT CAST(", value, " AS DATE))"]}

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :period_bound,
          expression: value,
          type: type
        },
        _query
      ),
      do:
        {:ok,
         [
           "CAST(",
           value,
           " AS ",
           case type do
             "date" -> "DATE"
             "instant" -> "TIMESTAMPTZ"
             _ -> "TIMESTAMP"
           end,
           ")"
         ]}

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: operation,
          expression: [start, finish],
          type: "decimal",
          path: []
        },
        _selecto
      )
      when operation in [:hours_between, :fractional_days_between] do
    divisor = if operation == :hours_between, do: "3600.0", else: "86400.0"

    {:ok,
     [
       "((EXTRACT(EPOCH FROM ",
       finish,
       ") - EXTRACT(EPOCH FROM ",
       start,
       ")) / ",
       divisor,
       ")"
     ]}
  end

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :epoch_datetime,
          expression: value,
          type: unit,
          path: []
        },
        _selecto
      )
      when unit in ["seconds", "milliseconds"] do
    scale = if unit == "milliseconds", do: "1000.0", else: "1.0"
    {:ok, ["(TIMESTAMP '1970-01-01' + (", value, " / ", scale, ") * INTERVAL '1 second')"]}
  end

  def render_computed_value(
        %Selecto.Dialect.ComputedValue{
          operation: :cast,
          expression: expression,
          type: type,
          path: []
        },
        _selecto
      ) do
    with {:ok, target} <- Map.fetch(@computed_casts, type),
         true <- computed_sql?(expression) do
      {:ok, computed_cast(expression, target)}
    else
      _ -> invalid_computed_value(:cast)
    end
  end

  # Whole calendar days from start to end: the difference of their dates.
  def render_computed_value(
        %Selecto.Dialect.ComputedValue{
          operation: :days_between,
          expression: [start, finish],
          type: "integer",
          path: []
        },
        _selecto
      ) do
    if computed_sql?(start) and computed_sql?(finish),
      do:
        {:ok,
         ["date_diff('day', CAST(", start, " AS TIMESTAMP), CAST(", finish, " AS TIMESTAMP))"]},
      else: invalid_computed_value(:days_between)
  end

  # A timestamp without a zone holds UTC.
  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :stored_instant,
          expression: value
        },
        _selecto
      ) do
    {:ok,
     [
       "(CASE WHEN typeof(",
       value,
       ") = 'TIMESTAMP WITH TIME ZONE' THEN CAST(",
       value,
       " AS TIMESTAMPTZ) ELSE CAST(",
       value,
       " AS TIMESTAMP) AT TIME ZONE 'UTC' END)"
     ]}
  end

  # The form of CAST(value AS VARCHAR) in a session of that zone, else in this
  # one; the offset only where the stored value has a zone.
  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :instant_text,
          expression: value,
          path: [zone, offset]
        },
        _selecto
      ) do
    zone = zone || "current_setting('TimeZone')"
    local = ["(", value, " AT TIME ZONE ", zone, ")"]
    text = ["CAST(", local, " AS VARCHAR)"]

    if offset == false do
      {:ok, text}
    else
      utc = ["(", value, " AT TIME ZONE 'UTC')"]
      stored = if offset == true, do: [], else: [" OR NOT ", offset]

      {:ok,
       [
         ["(", text, " || CASE WHEN NOT isfinite(", value, ")", stored, " THEN ''"],
         [" ELSE CASE WHEN ", local, " < ", utc, " THEN '-' ELSE '+' END"],
         " || REPLACE(strftime(TIMESTAMP '2000-01-01'",
         [" + TO_MINUTES(CAST(ABS(date_diff('minute', ", utc, ", ", local, ")) AS INTEGER))"],
         ", '%H:%M'), ':00', '') END)"
       ]}
    end
  end

  # Text with a zone or an offset after its time names an instant by itself.
  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :text_instant,
          expression: value,
          path: [zone]
        },
        _selecto
      ) do
    {:ok,
     [
       ["(CASE WHEN regexp_matches(CAST(", value, " AS VARCHAR), ':[0-9.]+ *([A-Za-z]|[+-])')"],
       [" THEN CAST(", value, " AS TIMESTAMPTZ)"],
       [" ELSE CAST(", value, " AS TIMESTAMP) AT TIME ZONE ", zone, " END)"]
     ]}
  end

  def render_computed_value(fragment, _selecto),
    do: invalid_computed_value(Map.get(fragment, :operation, :unknown))

  # DuckDB types a marker by the cast around it and Duckdbex binds text as text
  # only, so text is bound first and converted by a second cast. DuckDB evaluates
  # a cast of a cast marker before the value is bound, and fails; not so through
  # a subquery.
  defp computed_cast({:param, value} = marker, target)
       when is_binary(value) and target != "VARCHAR",
       do: marker |> computed_cast("VARCHAR") |> computed_cast(target)

  defp computed_cast(["CAST(", {:param, _value}, " AS ", target, ")"] = cast, target), do: cast

  defp computed_cast(["CAST(", {:param, _value}, " AS ", _type, ")"] = cast, target),
    do: ["CAST((SELECT ", cast, ") AS ", target, ")"]

  defp computed_cast(expression, target), do: ["CAST(", expression, " AS ", target, ")"]

  # Compiled SQL iodata with bound parameter markers, not empty.
  defp computed_sql?(value), do: sql?(value) and present?(value)

  defp sql?(value) when is_binary(value), do: true
  defp sql?(value) when is_integer(value), do: value in 0..255
  defp sql?({:param, _value}), do: true
  defp sql?(value) when is_list(value), do: Enum.all?(value, &sql?/1)
  defp sql?(_value), do: false

  defp present?(value) when is_binary(value), do: byte_size(value) > 0
  defp present?(value) when is_list(value), do: Enum.any?(value, &present?/1)
  defp present?(_value), do: true

  defp invalid_computed_value(operation) do
    {:error,
     Selecto.Error.validation_error("Invalid DuckDB computed-value fragment", %{
       operation: operation,
       unsupported_feature: :computed_value
     })}
  end

  # NULL sorts as the largest value, as in PostgreSQL.
  defp aggregate_order(terms) when terms in [nil, []], do: []

  defp aggregate_order(terms) do
    terms =
      Enum.map(terms, fn
        {column, :asc} -> [column, " ASC NULLS LAST"]
        {column, :desc} -> [column, " DESC NULLS FIRST"]
      end)

    [" ORDER BY ", Enum.intersperse(terms, ", ")]
  end

  defp unsupported_collection(operation) do
    {:error,
     Selecto.Error.validation_error("DuckDB does not support this collection operation", %{
       operation: operation,
       unsupported_feature: :collection_operation
     })}
  end

  defp temporal_conversion_requested?(options) do
    Map.get(options, :epoch_storage) not in [nil, false] or
      Map.get(options, :timezone) not in [nil, ""]
  end

  defp unsupported_datetime(operation) do
    {:error,
     Selecto.Error.validation_error("DuckDB does not support this datetime operation", %{
       operation: operation.operation,
       unsupported_feature: :datetime_operation
     })}
  end
end
