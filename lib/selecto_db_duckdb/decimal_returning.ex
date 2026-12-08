defmodule SelectoDBDuckDB.DecimalReturning do
  @moduledoc false

  # Duckdbex 0.3.21 returns a DECIMAL as `{unscaled, width, scale}`. For
  # widths 10-18 (a 64-bit value inside DuckDB) it builds `unscaled` with
  # `enif_make_int`, which keeps only the low 32 bits: a DECIMAL(12,2)
  # holding 21474836.48 comes back as -21474836.48.
  #
  # Reads keep that limit (README, "DECIMAL widths 10 to 18"). Portable
  # writes repair their RETURNING values from the same statement: each
  # returned column also returns `typeof(column)` and, when that type may
  # hold a DECIMAL of width 10-19, DuckDB's exact text of the value.
  # `typeof` is a constant, so DuckDB folds the test away for other columns.
  # Each affected value is rebuilt from the text, checked against the
  # driver's low 32 bits, and returned in the driver's own
  # `{unscaled, width, scale}` shape. Names in the SQL are the command's
  # own column names, quoted with the adapter's quoting; `RETURNING *` uses
  # `COLUMNS(*)`.

  alias Selecto.Write.Error

  @narrow 10..18

  @doc """
  Adds type and text columns to a portable write's RETURNING clause.

  `returned` is `:none`, `:all` or the returned column names, in the order
  the statement returns them. Returns `{text, plan}`; `plan` is `nil` for
  `:none`.
  """
  def returning(text, :none), do: {text, nil}

  def returning(text, :all) do
    {text <> ", typeof(COLUMNS(*)), " <> text_of("COLUMNS(*)"), :all}
  end

  def returning(text, names) when is_list(names) do
    quoted = Enum.map(names, &SelectoDBDuckDB.Adapter.quote_identifier/1)

    {text <>
       Enum.map_join(quoted, &(", typeof(" <> &1 <> ")")) <>
       Enum.map_join(quoted, &(", " <> text_of(&1))), length(names)}
  end

  defp text_of(column) do
    "CASE WHEN typeof(" <>
      column <> ") LIKE '%DECIMAL(1_,%' THEN CAST(" <> column <> " AS VARCHAR) END"
  end

  @doc "Rebuilds affected RETURNING values and drops the added columns."
  def finish_returning(result, nil), do: {:ok, result}

  def finish_returning(%{columns: columns, rows: rows} = result, plan) do
    total = length(columns)
    width = if plan == :all, do: div(total, 3), else: plan

    if total != 3 * width do
      refusal(:result_changed)
    else
      rows
      |> Enum.reduce_while({:ok, [], %{}}, fn row, {:ok, acc, memo} ->
        {values, rest} = :lists.split(width, row)
        {types, texts} = :lists.split(width, rest)

        case rebuild_row(values, types, texts, memo, []) do
          {:ok, values, memo} -> {:cont, {:ok, [values | acc], memo}}
          {:error, reason} -> {:halt, refusal(reason)}
        end
      end)
      |> case do
        {:ok, rows, memo} ->
          columns = Enum.take(columns, width)

          {:ok,
           result
           |> Map.merge(%{rows: Enum.reverse(rows), columns: columns})
           |> Map.put(
             :exact_decimals,
             exact_decimals(columns, first_types(result.rows, width), memo)
           )}

        error ->
          error
      end
    end
  end

  defp first_types([row | _rows], width), do: row |> Enum.drop(width) |> Enum.take(width)
  defp first_types([], _width), do: []

  # Columns whose type (from `typeof`, the same in every row) is a scalar
  # DECIMAL of width 10-18: column name => {width, scale}.
  defp exact_decimals(columns, types, memo) do
    columns
    |> Enum.zip(types)
    |> Enum.flat_map(fn {column, type} ->
      case Map.get_lazy(memo, type, fn -> classify(type) end) do
        {:fix, width, scale} -> if scalar_decimal?(type), do: [{column, {width, scale}}], else: []
        _ -> []
      end
    end)
    |> Map.new()
  end

  defp scalar_decimal?(type), do: not String.ends_with?(type, "]")

  @doc """
  A graph result for binding into child rows: the values of the columns
  finish_returning/2 typed as a scalar DECIMAL of width 10-18 (`exact`, its
  `:exact_decimals`) become Decimal structs. Nothing else is converted.
  """
  def bindable(%Selecto.Write.Result{rows: rows} = result, exact)
      when is_list(rows) and map_size(exact) > 0 do
    %{result | rows: Enum.map(rows, &bindable_row(&1, exact))}
  end

  def bindable(result, _exact), do: result

  defp bindable_row(row, exact) when is_map(row) do
    Map.new(row, fn {column, value} ->
      case {Map.get(exact, column), value} do
        {{width, scale}, {unscaled, width, scale}} when is_integer(unscaled) ->
          {column, Decimal.new(if(unscaled < 0, do: -1, else: 1), abs(unscaled), -scale)}

        _ ->
          {column, value}
      end
    end)
  end

  defp bindable_row(row, _exact), do: row

  defp rebuild_row([], [], [], memo, acc), do: {:ok, Enum.reverse(acc), memo}

  defp rebuild_row([value | values], [type | types], [text | texts], memo, acc) do
    {class, memo} = class_of(type, memo)

    case fix(value, class, text) do
      {:ok, value} -> rebuild_row(values, types, texts, memo, [value | acc])
      {:error, _reason} = error -> error
    end
  end

  # DuckDB reports one type per column, so each is classified once.
  defp class_of(type, memo) do
    case memo do
      %{^type => class} ->
        {class, memo}

      _ ->
        class = classify(type)
        {class, Map.put(memo, type, class)}
    end
  end

  defp fix(value, :keep, _text), do: {:ok, value}

  defp fix(value, {:fix, width, scale}, text) do
    case rebuild_value(value, text, width, scale) do
      {:ok, value, ""} -> {:ok, value}
      _ -> {:error, :text_mismatch}
    end
  end

  # A STRUCT, MAP or UNION whose type holds a width 10-18 DECIMAL, walked by
  # its type: any non-NULL value at such a DECIMAL's place is refused, and
  # nothing else is looked at.
  defp fix(value, {:walk, type}, _text) do
    if risky?(type, value), do: {:error, :nested_decimal}, else: {:ok, value}
  end

  # Type text this module cannot parse: refuse any value holding something of
  # a width 10-18 DECIMAL's shape. This refuses some values (a DATE in October
  # to December, an INTERVAL of 10 to 18 days) that hold no DECIMAL at all.
  defp fix(value, :refuse, _text) do
    if suspect?(value), do: {:error, :nested_decimal}, else: {:ok, value}
  end

  defp risky?(_type, nil), do: false
  defp risky?({:decimal, width, _scale}, _value), do: width in @narrow
  defp risky?(:other, _value), do: false
  defp risky?(:unknown, value), do: suspect?(value)
  defp risky?({:list, type}, value) when is_list(value), do: Enum.any?(value, &risky?(type, &1))

  defp risky?({:struct, fields}, value)
       when is_map(value) and map_size(value) == length(fields) do
    Enum.any?(fields, fn {name, type} ->
      case Map.fetch(value, name) do
        {:ok, field} -> risky?(type, field)
        :error -> true
      end
    end)
  end

  defp risky?({:map, key_type, value_type}, value) when is_list(value) do
    Enum.any?(value, fn
      {key, item} -> risky?(key_type, key) or risky?(value_type, item)
      _entry -> true
    end)
  end

  defp risky?({:union, members}, {tag, value}) when is_binary(tag) do
    case List.keyfind(members, tag, 0) do
      {^tag, type} -> risky?(type, value)
      nil -> true
    end
  end

  # The value does not have the shape its type gives it.
  defp risky?(_type, _value), do: true

  defp suspect?({unscaled, width, scale})
       when is_integer(unscaled) and width in @narrow and is_integer(scale),
       do: true

  defp suspect?(value) when is_list(value), do: Enum.any?(value, &suspect?/1)
  defp suspect?(value) when is_map(value), do: Enum.any?(value, fn {_k, v} -> suspect?(v) end)

  defp suspect?(value) when is_tuple(value),
    do: value |> Tuple.to_list() |> Enum.any?(&suspect?/1)

  defp suspect?(_value), do: false

  @doc false
  # :keep when the type holds no width 10-18 DECIMAL, {:fix, width, scale}
  # for such a DECIMAL or a LIST/ARRAY of one, {:walk, parsed_type} for
  # other types holding one, and :refuse when that type text does not parse.
  def classify(type) when is_binary(type) do
    case Regex.run(~r/\ADECIMAL\((\d+),(\d+)\)((?:\[\d*\])*)\z/, type) do
      [_, width, scale, _dims] ->
        width = String.to_integer(width)
        if width in @narrow, do: {:fix, width, String.to_integer(scale)}, else: :keep

      nil ->
        with true <- affected_type?(type),
             {:ok, parsed, ""} <- parse_type(type) do
          {:walk, parsed}
        else
          false -> :keep
          _ -> :refuse
        end
    end
  end

  def classify(_type), do: :refuse

  # DuckDB's type text, as `typeof` prints it, into {:decimal, w, s},
  # {:list, t}, {:struct, [{name, t}]}, {:union, [{tag, t}]}, {:map, k, v},
  # :other (a type that cannot hold a DECIMAL) or :unknown (text this parser
  # does not know that mentions a DECIMAL).
  defp parse_type("STRUCT(" <> rest), do: parse_fields(rest, :struct, [])
  defp parse_type("UNION(" <> rest), do: parse_fields(rest, :union, [])

  defp parse_type("MAP(" <> rest) do
    with {:ok, key, ", " <> rest} <- parse_type(rest),
         {:ok, value, ")" <> rest} <- parse_type(rest) do
      parse_suffix({:map, key, value}, rest)
    else
      _ -> :error
    end
  end

  defp parse_type("DECIMAL(" <> _ = text) do
    case Regex.run(~r/\ADECIMAL\((\d+),(\d+)\)/, text) do
      [match, width, scale] ->
        parse_suffix(
          {:decimal, String.to_integer(width), String.to_integer(scale)},
          binary_part(text, byte_size(match), byte_size(text) - byte_size(match))
        )

      nil ->
        :error
    end
  end

  defp parse_type(text) do
    case scan_other(text, 0, 0) do
      {:ok, 0} ->
        :error

      {:ok, size} ->
        <<base::binary-size(^size), rest::binary>> = text
        parse_suffix(if(String.contains?(base, "DECIMAL"), do: :unknown, else: :other), rest)

      :error ->
        :error
    end
  end

  # A type name such as `TIMESTAMP WITH TIME ZONE` or `ENUM('a', 'b')`: up to
  # a `,`, `)` or `[` outside parentheses and quotes.
  defp scan_other(text, size, depth) do
    case text do
      <<_::binary-size(^size)>> ->
        if depth == 0, do: {:ok, size}, else: :error

      <<_::binary-size(^size), c, _::binary>> when c in [?,, ?), ?[] and depth == 0 ->
        {:ok, size}

      <<_::binary-size(^size), ?(, _::binary>> ->
        scan_other(text, size + 1, depth + 1)

      <<_::binary-size(^size), ?), _::binary>> ->
        scan_other(text, size + 1, depth - 1)

      <<_::binary-size(^size), quote, _::binary>> when quote in [?', ?"] ->
        case skip_quoted(text, size + 1, quote) do
          {:ok, size} -> scan_other(text, size, depth)
          :error -> :error
        end

      _ ->
        scan_other(text, size + 1, depth)
    end
  end

  # Past a quoted string whose quote is doubled inside it.
  defp skip_quoted(text, size, quote) do
    case text do
      <<_::binary-size(^size), ^quote, ^quote, _::binary>> -> skip_quoted(text, size + 2, quote)
      <<_::binary-size(^size), ^quote, _::binary>> -> {:ok, size + 1}
      <<_::binary-size(^size), _, _::binary>> -> skip_quoted(text, size + 1, quote)
      _ -> :error
    end
  end

  defp parse_fields(text, kind, fields) do
    with {:ok, name, " " <> rest} <- parse_name(text),
         {:ok, type, rest} <- parse_type(rest) do
      fields = [{name, type} | fields]

      case rest do
        ", " <> rest -> parse_fields(rest, kind, fields)
        ")" <> rest -> parse_suffix({kind, Enum.reverse(fields)}, rest)
        _ -> :error
      end
    else
      _ -> :error
    end
  end

  # A field name: "quoted", with "" for a quote, or bare up to a space.
  defp parse_name("\"" <> rest), do: unquote_name(rest, [])

  defp parse_name(text) do
    case :binary.split(text, " ") do
      [name, rest] when name != "" ->
        if String.contains?(name, ["(", ")", ",", "\"", "[", "]"]),
          do: :error,
          else: {:ok, name, " " <> rest}

      _ ->
        :error
    end
  end

  defp unquote_name("\"\"" <> rest, acc), do: unquote_name(rest, [?" | acc])

  defp unquote_name("\"" <> rest, acc),
    do: {:ok, acc |> Enum.reverse() |> IO.iodata_to_binary(), rest}

  defp unquote_name(<<c, rest::binary>>, acc), do: unquote_name(rest, [c | acc])
  defp unquote_name(<<>>, _acc), do: :error

  # `[]` (LIST) and `[n]` (ARRAY) suffixes.
  defp parse_suffix(type, "[" <> rest) do
    case Regex.run(~r/\A\d*\]/, rest) do
      [match] ->
        parse_suffix(
          {:list, type},
          binary_part(rest, byte_size(match), byte_size(rest) - byte_size(match))
        )

      nil ->
        :error
    end
  end

  defp parse_suffix(type, rest), do: {:ok, type, rest}

  defp affected_type?(type) do
    ~r/DECIMAL\((\d+),\d+\)/
    |> Regex.scan(type, capture: :all_but_first)
    |> Enum.any?(fn [width] -> String.to_integer(width) in @narrow end)
  end

  defp rebuild_value(nil, nil, _width, _scale), do: {:ok, nil, ""}
  defp rebuild_value(nil, "NULL" <> rest, _width, _scale), do: {:ok, nil, rest}

  defp rebuild_value({truncated, width, scale}, text, width, scale)
       when is_integer(truncated) and is_binary(text) do
    {number, rest} = take_number(text, 0)

    with {:ok, unscaled} <- parse_decimal(number, scale),
         true <- fits?(unscaled, width),
         true <- low_bits(unscaled) == truncated do
      {:ok, {unscaled, width, scale}, rest}
    else
      _ -> :error
    end
  end

  defp rebuild_value(list, "[" <> rest, width, scale) when is_list(list),
    do: rebuild_list(list, rest, width, scale, [])

  defp rebuild_value(_value, _text, _width, _scale), do: :error

  defp rebuild_list([], "]" <> rest, _width, _scale, acc), do: {:ok, Enum.reverse(acc), rest}

  defp rebuild_list([value | values], text, width, scale, acc) do
    text = if acc == [], do: text, else: separator(text)

    case text && rebuild_value(value, text, width, scale) do
      {:ok, value, rest} -> rebuild_list(values, rest, width, scale, [value | acc])
      _ -> :error
    end
  end

  defp rebuild_list(_values, _text, _width, _scale, _acc), do: :error

  defp separator("," <> rest), do: String.trim_leading(rest, " ")
  defp separator(_text), do: nil

  defp take_number(text, size) do
    case text do
      <<_::binary-size(^size), c, _::binary>> when c in ?0..?9 or c in [?-, ?.] ->
        take_number(text, size + 1)

      _ ->
        <<number::binary-size(^size), rest::binary>> = text
        {number, rest}
    end
  end

  # Exact unscaled integer of DuckDB's text of a DECIMAL with `scale` places.
  defp parse_decimal("-" <> digits, scale) do
    with {:ok, unscaled} <- parse_unsigned(digits, scale), do: {:ok, -unscaled}
  end

  defp parse_decimal(digits, scale), do: parse_unsigned(digits, scale)

  defp parse_unsigned(text, scale) do
    case {String.split(text, "."), scale} do
      {[whole], 0} ->
        digits_value(whole)

      {[whole, fraction], scale} when scale > 0 and byte_size(fraction) == scale ->
        digits_value(whole <> fraction)

      _ ->
        :error
    end
  end

  defp digits_value(""), do: :error

  defp digits_value(digits) do
    if all_digits?(digits), do: {:ok, String.to_integer(digits)}, else: :error
  end

  defp all_digits?(<<c, rest::binary>>) when c in ?0..?9, do: all_digits?(rest)
  defp all_digits?(<<>>), do: true
  defp all_digits?(_text), do: false

  # The signed low 32 bits: what the driver returns for a width 10-18 value.
  defp low_bits(unscaled) do
    <<low::signed-32>> = <<unscaled::32>>
    low
  end

  # Widths 10-18 only, so the limit is below 2^63.
  for width <- @narrow do
    defp fits?(unscaled, unquote(width)),
      do:
        unscaled > -unquote(Integer.pow(10, width)) and unscaled < unquote(Integer.pow(10, width))
  end

  defp refusal(reason) do
    {:error,
     Error.new(
       :unsupported_returning,
       "DuckDB driver cannot return this DECIMAL (width 10 to 18) exactly; " <>
         "leave the column out of RETURNING or widen it",
       details: %{adapter: :duckdb, reason: :inexact_driver_decimal, detail: reason}
     )}
  end
end
