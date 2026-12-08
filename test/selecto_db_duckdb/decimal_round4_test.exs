defmodule SelectoDBDuckDB.DecimalRound4Test do
  use ExUnit.Case, async: false

  alias Selecto.Write.{Command, Error}
  alias SelectoDBDuckDB.WriteCompiler

  test "long decimal text, large integers and extreme exponents refuse promptly" do
    inputs =
      Enum.map([30_000, 100_000, 200_000, 400_000], fn zeros ->
        {"text with #{zeros} trailing zeros", "1" <> String.duplicate("0", zeros)}
      end) ++
        [
          {"long fractional text", "0.5" <> String.duplicate("0", 200_000)},
          {"huge positive integer", Integer.pow(10, 100_000)},
          {"huge negative integer", -Integer.pow(10, 100_000)},
          {"huge positive exponent", "1e999999999"},
          {"huge negative exponent", "1e-999999999"},
          {"bounded text with enormous exponent", "1e-" <> String.duplicate("9", 990)}
        ]

    for {label, value} <- inputs, form <- [value, {:literal, value}, {:context, :v}] do
      {elapsed, result} = :timer.tc(fn -> compile(form, context: %{v: value}) end)
      assert {:error, %Error{type: :invalid_value}} = result
      assert elapsed < 500_000, "#{label} took #{elapsed / 1000} ms"
    end
  end

  test "decimal limits apply after trimming and preserve exact boundary values" do
    for value <- [Integer.pow(10, 38), -Integer.pow(10, 38)] do
      assert {:error, %Error{type: :invalid_value}} = compile(value)
    end

    for value <- [Integer.pow(10, 38) - 1, 1 - Integer.pow(10, 38)] do
      assert {:ok, %{params: [%Decimal{} = decimal]}} = compile(value)
      assert Decimal.equal?(decimal, Decimal.new(value))
    end

    literal = "0.5" <> String.duplicate("0", 997)
    assert byte_size(literal) == 1_000
    assert {:ok, %{params: [decimal]}} = compile("\t\r\n " <> literal <> " \v\f")
    assert Decimal.equal?(decimal, Decimal.new("0.5"))
    assert {:error, %Error{type: :invalid_value}} = compile(literal <> "0")
  end

  defp compile(value, opts \\ []) do
    WriteCompiler.compile(
      %Command{
        operation: :insert,
        relation: :d,
        assignments: [%{field: :v, value: value}],
        metadata: %{field_types: %{v: :decimal}}
      },
      opts
    )
  end
end
