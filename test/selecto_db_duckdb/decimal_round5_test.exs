defmodule SelectoDBDuckDB.DecimalRound5Test do
  use ExUnit.Case, async: false

  alias Selecto.Write.{Command, Error}
  alias SelectoDBDuckDB.WriteCompiler

  # Whitespace inside decimal text used to be trimmed by a backtracking regex
  # before the size check, which cost time quadratic in the whitespace run.
  test "decimal text with long inner whitespace runs is refused in linear time" do
    shapes = [
      {"digit, spaces, digit", fn n -> "1" <> String.duplicate(" ", n) <> "1" end},
      {"decimal, spaces, letter", fn n -> "1.5" <> String.duplicate(" ", n) <> "x" end},
      {"decimal, tabs, dot", fn n -> "1.5" <> String.duplicate("\t", n) <> "." end},
      {"too long after trimming",
       fn n -> String.duplicate(" ", n) <> "1" <> String.duplicate("0", 1_000) <> "\n" end},
      {"whitespace only", fn n -> String.duplicate(" \t", div(n, 2)) end}
    ]

    for {label, build} <- shapes,
        size <- [100_000, 1_000_000],
        guarded <- [false, true] do
      value = build.(size)

      {elapsed, result} =
        :timer.tc(fn -> WriteCompiler.compile(command(value, guarded), []) end)

      assert {:error, %Error{type: :invalid_value}} = result,
             "#{label} at #{size} bytes: #{inspect(result, limit: 5)}"

      assert elapsed < 200_000, "#{label} at #{size} bytes took #{elapsed / 1000} ms"
    end

    # The 1,000-byte limit still applies after trimming, so a valid literal
    # inside a megabyte of surrounding whitespace is accepted promptly.
    padding = String.duplicate(" ", 1_000_000)
    literal = "0.5" <> String.duplicate("0", 997)

    {elapsed, result} =
      :timer.tc(fn ->
        WriteCompiler.compile(command(padding <> literal <> padding, false), [])
      end)

    assert {:ok, %{params: [_id, decimal]}} = result
    assert Decimal.equal?(decimal, Decimal.new("0.5"))
    assert elapsed < 200_000, "padded literal took #{elapsed / 1000} ms"
  end

  defp command(value, guarded) do
    metadata = %{field_types: %{id: :integer, v: :decimal}}

    metadata =
      if guarded,
        do:
          Map.put(metadata, :foreign_key_guards, [
            %{field: :v, relation: :parents, target_field: :v}
          ]),
        else: metadata

    %Command{
      operation: :insert,
      relation: :d,
      assignments: [%{field: :id, value: 1}, %{field: :v, value: value}],
      metadata: metadata,
      returning: :none
    }
  end
end
