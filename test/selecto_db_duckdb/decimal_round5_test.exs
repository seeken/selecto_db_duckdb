defmodule SelectoDBDuckDB.DecimalRound5Test do
  use ExUnit.Case, async: false

  alias Selecto.Write.{Command, Error}
  alias SelectoDBDuckDB.{Adapter, WriteCompiler}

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

      assert elapsed < 2_000_000, "#{label} at #{size} bytes took #{elapsed / 1000} ms"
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
    assert elapsed < 2_000_000, "padded literal took #{elapsed / 1000} ms"
  end

  # A Decimal on a text field is compared as the text it stores; a Decimal on
  # any other field never casts a VARCHAR parent key (which rounded it, and
  # failed on non-numeric keys).
  test "guarded Decimals against text parent keys compare exact text and store it" do
    cases = [
      {["1.004"], "1", :cardinality_mismatch},
      {["1.004"], "1.004", "1.004"},
      {["1.5"], "2", :cardinality_mismatch},
      {["1.5"], "1", :cardinality_mismatch},
      {["1.5"], "1.5", "1.5"},
      {["1.5", "abc"], "1.5", "1.5"},
      {["1.5", "abc"], "2", :cardinality_mismatch},
      {["abc", "-0.25", "x1"], "-0.25", "-0.25"},
      # Compared as DuckDB's text of the exact Decimal, which has no
      # trailing zeros: other spellings of an equal number are refused.
      {["1.50"], "1.50", :cardinality_mismatch},
      {["1.50"], "1.5", :cardinality_mismatch},
      {["100"], "1E+2", "100"}
    ]

    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)
    sql!(c, "CREATE TABLE parents(v VARCHAR, tenant_id INTEGER)")

    for {child_sql, types} <- [
          {"VARCHAR", [:string, "string", :text, "text"]},
          {"DECIMAL(38,10)", [nil, :decimal, :numeric, "numeric"]}
        ] do
      sql!(c, "DROP TABLE IF EXISTS d")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v #{child_sql})")

      for {parents, text, expected} <- cases,
          type <- types,
          branch <- [:insert, :update, :upsert_insert, :upsert_conflict],
          tenant? <- [false, true] do
        sql!(c, "DELETE FROM parents")
        for parent <- parents, do: sql!(c, "INSERT INTO parents VALUES ('#{parent}', 42)")
        reset!(c, branch)
        value = Decimal.new(text)
        cmd = command(branch, value, type, tenant?)
        result = Adapter.execute_write_unsafe(c, cmd, [])
        label = "#{inspect(parents)} #{text} #{inspect(type)} #{branch} tenant=#{tenant?}"

        case expected do
          :cardinality_mismatch ->
            assert {:error, %Error{type: :cardinality_mismatch}} = result, label
            assert rows(c) == original_rows(branch, child_sql), label

          stored when child_sql == "VARCHAR" ->
            assert {:ok, _} = result, label
            assert rows(c) == [[1, stored]], label
            # The stored text is the compared text: the child joins its parent.
            assert sql!(c, "SELECT count(*) FROM d JOIN parents p ON d.v = p.v") == [[1]]

          _stored ->
            assert {:ok, _} = result, label
            assert [[1, stored]] = rows(c), label
            assert Decimal.equal?(Decimal.new(stored), value), label
        end
      end
    end
  end

  # DuckDB compares a DECIMAL with a DOUBLE/FLOAT key as a double. Only a
  # Decimal that is exactly a double may match one; it is compared as that
  # double, whatever the field's declared type.
  test "guarded Decimals against floating parent keys match only exact doubles" do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)

    for parent_sql <- ["DOUBLE", "FLOAT"] do
      sql!(c, "DROP TABLE IF EXISTS parents")
      sql!(c, "CREATE TABLE parents(v #{parent_sql}, tenant_id INTEGER)")

      sql!(
        c,
        "INSERT INTO parents VALUES (1.0, 42), (0.1, 42), (1.5, 42), (0.25, 42), " <>
          "(9007199254740992, 42)"
      )

      sql!(c, "DROP TABLE IF EXISTS d")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,20))")

      refused =
        ["1.0000000000000001", "0.1", "9007199254740993"] ++
          if(parent_sql == "FLOAT", do: ["0.1000000000000000055511151231257827"], else: [])

      accepted =
        ["1", "1.5", "0.25", "9007199254740992"] ++
          if parent_sql == "FLOAT",
            do: ["0.100000001490116119384765625"],
            else: ["0.1000000000000000055511151231257827021181583404541015625"]

      for type <- [nil, :decimal, :string],
          branch <- [:insert, :update, :upsert_insert, :upsert_conflict],
          tenant? <- [false, true] do
        for text <- refused do
          reset!(c, branch)
          cmd = command(branch, Decimal.new(text), type, tenant?)

          assert {:error, %Error{type: :cardinality_mismatch}} =
                   Adapter.execute_write_unsafe(c, cmd, []),
                 "#{parent_sql} #{text} #{inspect(type)} #{branch}"
        end

        for text <- accepted,
            byte_size(text) <= 40 do
          reset!(c, branch)
          cmd = command(branch, Decimal.new(text), type, tenant?)

          assert {:ok, _} = Adapter.execute_write_unsafe(c, cmd, []),
                 "#{parent_sql} #{text} #{inspect(type)} #{branch}"
        end
      end
    end
  end

  # Typed integer fields keep the exact DECIMAL comparison against numeric
  # keys and compare text keys as text.
  test "guarded Decimals on integer fields against text and integer keys" do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)

    for {parent_sql, parents, accepted, refused} <- [
          {"VARCHAR", "('1.5', 42), ('abc', 42), ('2', 42)", ["2", "2.0"], ["1", "3"]},
          {"HUGEINT", "(2, 42), (1000000000000000000000000000000, 42)", ["2"], ["3"]},
          {"BIGINT", "(2, 42)", ["2.00"], ["3"]}
        ] do
      sql!(c, "DROP TABLE IF EXISTS parents")
      sql!(c, "CREATE TABLE parents(v #{parent_sql}, tenant_id INTEGER)")
      sql!(c, "INSERT INTO parents VALUES #{parents}")
      sql!(c, "DROP TABLE IF EXISTS d")
      sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v BIGINT)")

      for type <- [:integer, :bigint], branch <- [:insert, :update], tenant? <- [false, true] do
        for text <- accepted do
          reset!(c, branch)
          cmd = command(branch, Decimal.new(text), type, tenant?)
          assert {:ok, _} = Adapter.execute_write_unsafe(c, cmd, []), "#{parent_sql} #{text}"
          assert rows(c) == [[1, "2"]]
        end

        for text <- refused do
          reset!(c, branch)
          cmd = command(branch, Decimal.new(text), type, tenant?)

          assert {:error, %Error{type: :cardinality_mismatch}} =
                   Adapter.execute_write_unsafe(c, cmd, []),
                 "#{parent_sql} #{text}"
        end
      end
    end
  end

  # Zero passes the precision check with any exponent, but binding it used to
  # spell out every exponent digit and raise inside the transaction.
  test "zero with any exponent on a decimal field stores zero" do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)
    sql!(c, "CREATE TABLE d(id INTEGER PRIMARY KEY, v DECIMAL(38,10))")

    for value <- [
          "0e100000",
          "-0e5000000",
          "0.000e5000000",
          "0e-100000",
          "0e" <> String.duplicate("9", 990),
          "0e-" <> String.duplicate("9", 990),
          "0e39",
          "0e-39",
          Decimal.new(1, 0, 100_000),
          Decimal.new(-1, 0, -100_000)
        ],
        guarded <- [false, true] do
      sql!(c, "DELETE FROM d")
      cmd = command(value, guarded)
      {elapsed, compiled} = :timer.tc(fn -> WriteCompiler.compile(cmd, []) end)
      assert elapsed < 2_000_000
      assert {:ok, %{params: [1, zero | _]}} = compiled
      assert zero.coef == 0 and zero.exp == 0

      unless guarded do
        assert {:ok, _} = Adapter.execute_write_unsafe(c, cmd, [])
        assert rows(c) == [[1, "0.0000000000"]]
      end
    end

    # Zeros whose exponent is a DuckDB scale keep it, as before.
    assert {:ok, %{params: [1, zero]}} = WriteCompiler.compile(command("0.000", false), [])
    assert zero == Decimal.new("0.000")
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

  defp command(branch, value, type, tenant?) do
    op = if branch in [:upsert_insert, :upsert_conflict], do: :upsert, else: branch
    guard = %{field: :v, relation: :parents, target_field: :v}

    guard =
      if tenant?, do: Map.merge(guard, %{tenant_field: :tenant_id, tenant_value: 42}), else: guard

    metadata = %{foreign_key_guards: [guard], conflict_target: [:id], upsert_update_fields: [:v]}
    metadata = if type, do: Map.put(metadata, :field_types, %{v: type}), else: metadata

    %Command{
      operation: op,
      relation: :d,
      assignments:
        if(op == :update,
          do: [%{field: :v, value: value}],
          else: [%{field: :id, value: 1}, %{field: :v, value: value}]
        ),
      predicate: {:eq, {:field, :id}, 1},
      metadata: metadata
    }
  end

  defp reset!(c, branch) do
    sql!(c, "DELETE FROM d")
    if branch in [:update, :upsert_conflict], do: sql!(c, "INSERT INTO d VALUES(1, 0)")
  end

  defp original_rows(branch, child_sql) do
    zero = if String.starts_with?(child_sql, "DECIMAL"), do: "0.0000000000", else: "0"
    if branch in [:update, :upsert_conflict], do: [[1, zero]], else: []
  end

  defp rows(c), do: sql!(c, "SELECT id, CAST(v AS VARCHAR) FROM d ORDER BY id")

  defp sql!(c, text) do
    {:ok, result} = Adapter.execute(c, text, [], [])
    result.rows
  end
end
