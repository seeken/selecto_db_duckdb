defmodule SelectoDBDuckDB.WriteValue do
  @moduledoc false
  # A cast to the column's type would round 1.5 to 2, read 3 as true and 1 as a
  # UUID, and the driver fails without naming the value. So a write checks the
  # values that it assigns itself.

  alias Selecto.SQL.TypedParam
  alias Selecto.Write.Error

  @ranges %{
    "integer" => -2_147_483_648..2_147_483_647,
    "bigint" => -9_223_372_036_854_775_808..9_223_372_036_854_775_807
  }
  @json ~w(json jsonb map)
  @datetimes ~w(datetime naive_datetime utc_datetime)
  @text_structs [Date, Time, NaiveDateTime, DateTime, Decimal]
  @uuid ~r/\A[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}\z/

  @doc "The assigned value, when it is one of the declared type."
  @spec check(term(), term(), term()) :: {:ok, term()} | {:error, Error.t()}
  def check(_field, _type, {:literal, value} = literal)
      when is_nil(value) or is_struct(value, TypedParam),
      do: {:ok, literal}

  # The database's clock, and what a preview shows for the value of another row.
  def check(_field, _type, {:literal, value} = literal)
      when is_tuple(value) and elem(value, 0) in [:system, :generated],
      do: {:ok, literal}

  def check(field, type, {:literal, value}) when is_atom(type) or is_binary(type) do
    kind = kind(type)

    cond do
      kind in @json -> json(field, type, value)
      valid?(kind, value) -> {:ok, {:literal, value}}
      true -> refused(field, type)
    end
  end

  def check(_field, _type, value), do: {:ok, value}

  # Any value of a JSON column is stored as JSON, so text is a JSON string.
  defp json(field, type, value) do
    case Jason.encode(value) do
      {:ok, json} -> {:ok, {:literal, json}}
      {:error, _reason} -> refused(field, type)
    end
  rescue
    Protocol.UndefinedError -> refused(field, type)
  end

  defp refused(field, type) do
    {:error,
     Error.new(:invalid_value, "the value is not one of the column's type",
       details: %{field: to_string(field), type: type}
     )}
  end

  defp kind(type), do: type |> to_string() |> String.replace_suffix("_usec", "")

  defp valid?(kind, value) when is_map_key(@ranges, kind), do: integer?(value, @ranges[kind])

  defp valid?("float", %Decimal{coef: coef}), do: is_integer(coef)
  defp valid?("float", value), do: is_number(value)

  defp valid?("boolean", %Decimal{coef: coef} = value) when is_integer(coef),
    do: Decimal.equal?(value, 0) or Decimal.equal?(value, 1)

  defp valid?("boolean", value), do: is_boolean(value)

  defp valid?(kind, value) when kind in ["uuid", "binary_id"],
    do: is_binary(value) and Regex.match?(@uuid, value)

  defp valid?(kind, value) when kind in ["string", "text"] do
    if is_binary(value),
      do: String.valid?(value),
      else: is_struct(value) and value.__struct__ in @text_structs
  end

  defp valid?("date", value) when is_binary(value), do: match?({:ok, _}, Date.from_iso8601(value))
  defp valid?("date", value), do: is_struct(value, Date)

  defp valid?("time", value) when is_binary(value), do: match?({:ok, _}, Time.from_iso8601(value))
  defp valid?("time", value), do: is_struct(value, Time)

  # Text has been read as a time already.
  defp valid?(kind, value) when kind in @datetimes,
    do:
      is_binary(value) or is_struct(value, NaiveDateTime) or is_struct(value, DateTime) or
        is_struct(value, Date)

  # A decimal is checked as it is bound, and what another type takes is not known.
  defp valid?(_kind, _value), do: true

  defp integer?(value, range) when is_integer(value), do: value in range

  defp integer?(%Decimal{coef: coef, exp: exp} = value, range)
       when is_integer(coef) and exp in -40..20,
       do: Decimal.integer?(value) and Decimal.to_integer(value) in range

  defp integer?(_value, _range), do: false
end
