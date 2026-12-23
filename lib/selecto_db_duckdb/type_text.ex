defmodule SelectoDBDuckDB.TypeText do
  @moduledoc false

  # DuckDB's text of a type, as DESCRIBE and typeof print it, as a tree:
  #
  #   {:decimal, width, scale}
  #   {:list, type}                  type[]
  #   {:array, type, size}           type[size]
  #   {:struct, [{name, type}]}      STRUCT(name type, ...)
  #   {:union, [{tag, type}]}        UNION(tag type, ...)
  #   {:map, key_type, value_type}   MAP(key, value)
  #   {:other, text}                 any other type, kept as DuckDB wrote it
  #
  # render/1 writes a tree back as type text DuckDB accepts in a CAST.

  alias SelectoDBDuckDB.TimeValue

  @narrow 10..18

  @doc "Widths of DECIMAL Duckdbex 0.3.21 truncates to their low 32 bits."
  def narrow_widths, do: @narrow

  @doc "`{:ok, tree}`, or `:error` for text this parser does not know."
  def parse(text) when is_binary(text) do
    case parse_type(text) do
      {:ok, type, ""} -> {:ok, type}
      _ -> :error
    end
  end

  def parse(_text), do: :error

  @doc "Whether a type text names a DECIMAL of width 10 to 18 anywhere in it."
  def mentions_narrow?(text) when is_binary(text) do
    ~r/DECIMAL\((\d+),\s*\d+\)/
    |> Regex.scan(text, capture: :all_but_first)
    |> Enum.any?(fn [width] -> String.to_integer(width) in @narrow end)
  end

  @doc "Whether the tree holds a DECIMAL of width 10 to 18."
  def narrow?({:decimal, width, _scale}), do: width in @narrow
  def narrow?(type), do: Enum.any?(children(type), &narrow?/1)

  @doc "Whether the tree holds any DECIMAL."
  def decimal?({:decimal, _width, _scale}), do: true
  def decimal?(type), do: Enum.any?(children(type), &decimal?/1)

  @doc "Whether the tree holds a date or a time that has an Elixir value."
  def time?({:decimal, _width, _scale}), do: false
  def time?({:other, name}), do: TimeValue.time_type?(name)
  def time?(type), do: Enum.any?(children(type), &time?/1)

  @doc "Whether the tree holds a 128-bit integer, which the driver returns as a tuple."
  def huge?({:decimal, _width, _scale}), do: false
  def huge?({:other, name}), do: name in ["HUGEINT", "UHUGEINT"]
  def huge?(type), do: Enum.any?(children(type), &huge?/1)

  @doc """
  SQL that is true when `value`, of this type, holds an infinite date or time;
  nil for a type that has none.
  """
  def infinite(type, value, depth \\ 0)

  def infinite({:other, name}, value, _depth),
    do: if(name != "TIME" and TimeValue.time_type?(name), do: "NOT isfinite(" <> value <> ")")

  def infinite({:decimal, _width, _scale}, _value, _depth), do: nil
  def infinite({:list, type}, value, depth), do: infinite_item(type, value, depth)
  def infinite({:array, type, _size}, value, depth), do: infinite_item(type, value, depth)

  def infinite({:map, key, item}, value, depth) do
    any_infinite([
      infinite_item(key, "map_keys(" <> value <> ")", depth),
      infinite_item(item, "map_values(" <> value <> ")", depth)
    ])
  end

  def infinite({kind, fields}, value, depth) when kind in [:struct, :union] do
    fields
    |> Enum.map(fn {name, type} ->
      name = "'" <> String.replace(name, "'", "''") <> "'"
      infinite(type, "#{kind}_extract(#{value}, #{name})", depth)
    end)
    |> any_infinite()
  end

  defp infinite_item(type, value, depth) do
    item = "selecto_item_#{depth}"

    if test = infinite(type, item, depth + 1),
      do: "list_bool_or(list_transform(#{value}, lambda #{item}: #{test}))"
  end

  # A NULL part decides nothing.
  defp any_infinite(tests) do
    case Enum.reject(tests, &is_nil/1) do
      [] -> nil
      tests -> "(" <> Enum.map_join(tests, " OR ", &"coalesce(#{&1}, false)") <> ")"
    end
  end

  @infinity_error "selecto: an infinite date or time"

  @doc """
  `infinite/3` for a type that is known only as `type`, SQL of its text. It is
  also true for a type that holds both a time and text with the word "infinity".
  """
  def infinite_text(type, value) do
    "((#{type} LIKE '%DATE%' OR #{type} LIKE '%TIMESTAMP%') AND " <>
      "CAST(#{value} AS VARCHAR) LIKE '%infinity%')"
  end

  @doc """
  SQL that fails the statement. The driver ends the whole VM for an infinite
  TIMESTAMP and gives a finite value for an infinite DATE or TIMESTAMP_NS, so
  such a value must not reach it.
  """
  def infinity_error, do: "error('" <> @infinity_error <> "')"

  @doc "Whether DuckDB's error is that of `infinity_error/0`."
  def infinity_error?(reason), do: is_binary(reason) and String.contains?(reason, @infinity_error)

  defp children({:list, type}), do: [type]
  defp children({:array, type, _size}), do: [type]
  defp children({kind, fields}) when kind in [:struct, :union], do: Enum.map(fields, &elem(&1, 1))
  defp children({:map, key, value}), do: [key, value]
  defp children({:other, _text}), do: []

  @doc """
  The tree with each DECIMAL of width 10 to 18 widened to width 38 and the
  same scale. Every value of the narrow type is a value of the wide one.
  """
  def widen({:decimal, width, scale}) when width in @narrow, do: {:decimal, 38, scale}
  def widen({:decimal, _width, _scale} = type), do: type
  def widen({:list, type}), do: {:list, widen(type)}
  def widen({:array, type, size}), do: {:array, widen(type), size}

  def widen({kind, fields}) when kind in [:struct, :union],
    do: {kind, Enum.map(fields, fn {name, type} -> {name, widen(type)} end)}

  def widen({:map, key, value}), do: {:map, widen(key), widen(value)}
  def widen({:other, _text} = type), do: type

  @doc "Type text for a CAST."
  def render({:decimal, width, scale}), do: "DECIMAL(#{width},#{scale})"
  def render({:list, type}), do: render(type) <> "[]"
  def render({:array, type, size}), do: render(type) <> "[" <> size <> "]"
  def render({:struct, fields}), do: "STRUCT(" <> render_fields(fields) <> ")"
  def render({:union, fields}), do: "UNION(" <> render_fields(fields) <> ")"
  def render({:map, key, value}), do: "MAP(" <> render(key) <> ", " <> render(value) <> ")"
  def render({:other, text}), do: text

  defp render_fields(fields) do
    Enum.map_join(fields, ", ", fn {name, type} ->
      "\"" <> String.replace(name, "\"", "\"\"") <> "\" " <> render(type)
    end)
  end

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
        parse_suffix({:other, base}, rest)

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
    case Regex.run(~r/\A(\d*)\]/, rest) do
      [match, size] ->
        type = if size == "", do: {:list, type}, else: {:array, type, size}

        parse_suffix(
          type,
          binary_part(rest, byte_size(match), byte_size(rest) - byte_size(match))
        )

      nil ->
        :error
    end
  end

  defp parse_suffix(type, rest), do: {:ok, type, rest}
end
