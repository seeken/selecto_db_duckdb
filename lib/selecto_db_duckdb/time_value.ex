defmodule SelectoDBDuckDB.TimeValue do
  @moduledoc false

  # Duckdbex returns a DATE as `{year, month, day}`, a TIME as `{hour, minute,
  # second, fraction}` and each TIMESTAMP as a tuple of both. The unit of the
  # fraction is that of the type, so the type decides how a value is read.

  @units %{
    "TIMESTAMP" => 1,
    "TIMESTAMP_S" => 1,
    "TIMESTAMP_MS" => 1_000,
    "TIMESTAMP_NS" => {:div, 1_000}
  }
  @types ["DATE", "TIME", "TIMESTAMP WITH TIME ZONE" | Map.keys(@units)]

  @doc "Whether DuckDB's text of a type names a date or a time that `decode/2` reads."
  def time_type?(type), do: type in @types

  @doc "The driver's value of such a type as `{:ok, value}`; `:error` for one that Elixir has no value for."
  def decode({year, month, day}, "DATE"), do: ok(Date.new(year, month, day))

  def decode({hour, minute, second, microsecond}, "TIME"),
    do: ok(Time.new(hour, minute, second, {microsecond, 6}))

  def decode(value, "TIMESTAMP WITH TIME ZONE") do
    with {:ok, naive} <- decode(value, "TIMESTAMP"), do: DateTime.from_naive(naive, "Etc/UTC")
  end

  def decode({{year, month, day}, {hour, minute, second, fraction}}, type)
      when is_map_key(@units, type) do
    fraction = {microseconds(fraction, @units[type]), 6}
    ok(NaiveDateTime.new(year, month, day, hour, minute, second, fraction))
  end

  def decode(_value, _type), do: :error

  # As DuckDB's own cast to TIMESTAMP, which drops the rest.
  defp microseconds(fraction, {:div, unit}), do: div(fraction, unit)
  defp microseconds(fraction, unit), do: fraction * unit

  defp ok({:ok, value}), do: {:ok, value}
  defp ok({:error, _reason}), do: :error
end
