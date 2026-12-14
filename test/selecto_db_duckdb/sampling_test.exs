defmodule SelectoDBDuckDB.SamplingTest do
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.{Adapter, Provenance, Sampling}
  alias SelectoDBDuckDB.Analytics, as: A

  # 600,000 rows span several DuckDB row groups (122,880 rows each), so a
  # multi-threaded scan really runs in parallel. Every value is derived
  # from the row id; magnitudes alternate between 1e12 and 1e-6 so a DOUBLE
  # sum depends on the order it is accumulated in.
  @rows 600_000

  setup do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)

    for sql <- [
          "CREATE TABLE m AS SELECT i AS id, " <>
            "CAST(i AS DOUBLE) * CAST(0.7071067811865476 AS DOUBLE) * " <>
            "(CASE WHEN i % 3 = 0 THEN CAST(1e12 AS DOUBLE) ELSE CAST(1e-6 AS DOUBLE) END) AS f, " <>
            "CAST(i * 10000.01 AS DECIMAL(15,2)) AS amount " <>
            "FROM range(#{@rows}) t(i)",
          ~s|CREATE TABLE "we""ird" AS SELECT i AS id FROM range(1000) t(i)|
        ] do
      assert {:ok, _} = Adapter.execute(c, sql, [], [])
    end

    %{c: c}
  end

  defp rows!(c, sql, params \\ []) do
    assert {:ok, %{rows: rows}} = Adapter.execute(c, sql, params, [])
    rows
  end

  defp set_threads!(c, threads), do: rows!(c, "SET threads = #{threads}")

  defp reason(result) do
    assert {:error, %Selecto.Error{type: :validation_error, details: %{reason: reason}}} = result
    reason
  end

  # Bit-for-bit: the external term format distinguishes every float bit
  # pattern (and 0.0 from -0.0), unlike ==.
  defp bits(term), do: :erlang.term_to_binary(term)

  describe "rendering" do
    test "canonical options render TABLESAMPLE and USING SAMPLE with REPEATABLE" do
      assert Sampling.tablesample(method: :bernoulli, percent: 10, seed: 42) ==
               "TABLESAMPLE bernoulli(10 PERCENT) REPEATABLE (42)"

      assert Sampling.tablesample(method: :system, percent: 2.5, seed: 0) ==
               "TABLESAMPLE system(2.5 PERCENT) REPEATABLE (0)"

      assert Sampling.tablesample(method: :reservoir, rows: 100, seed: 2_147_483_647) ==
               "TABLESAMPLE reservoir(100 ROWS) REPEATABLE (2147483647)"

      assert Sampling.tablesample(method: :reservoir, percent: Decimal.new("12.50")) ==
               "TABLESAMPLE reservoir(12.50 PERCENT)"

      assert Sampling.using_sample(%{"method" => "BERNOULLI", "percent" => 100, "seed" => 7}) ==
               "USING SAMPLE bernoulli(100 PERCENT) REPEATABLE (7)"

      assert Sampling.using_sample(%{method: "System", percent: 0, repeatable: false}) ==
               "USING SAMPLE system(0 PERCENT)"

      assert Sampling.relation({"main", ~s|we"ird|},
               method: :bernoulli,
               percent: 5,
               seed: 1,
               as: "w"
             ) ==
               ~s|"main"."we""ird" AS "w" TABLESAMPLE bernoulli(5 PERCENT) REPEATABLE (1)|

      assert A.tablesample(:system, {10, :percent}, seed: 3) ==
               "TABLESAMPLE system(10 PERCENT) REPEATABLE (3)"

      assert A.sample(:bernoulli, {12.5, :percent}, seed: 42) ==
               "USING SAMPLE bernoulli(12.5 PERCENT) REPEATABLE (42)"
    end

    test "new/1 returns the validated sample and its provenance map" do
      assert {:ok, sampling} = Sampling.new(method: :bernoulli, percent: 10, seed: 42)

      assert sampling == %Sampling{
               method: :bernoulli,
               percent: 10,
               rows: nil,
               seed: 42,
               repeatable: true
             }

      assert Sampling.to_map(sampling) == %{
               method: :bernoulli,
               percent: 10,
               rows: nil,
               seed: 42,
               repeatable: true,
               clause: "TABLESAMPLE bernoulli(10 PERCENT) REPEATABLE (42)"
             }

      assert {:ok, %Sampling{repeatable: false, seed: nil}} =
               Sampling.new(method: :system, percent: 1)

      assert {:ok, ^sampling} = Sampling.new(sampling)
    end
  end

  describe "validation" do
    test "out-of-range and non-numeric sizes are refused" do
      for percent <- [101, -1, 100.0001, -0.5, "10", "10%", :nan, :infinity, true, nil, [10]] do
        assert reason(Sampling.new(method: :bernoulli, percent: percent)) in [
                 :invalid_percent,
                 :size_required
               ],
               "percent #{inspect(percent)} was accepted"
      end

      for percent <- ["NaN", "Infinity", "-Infinity", "100.0000001", "-0.1"] do
        assert reason(Sampling.new(method: :system, percent: Decimal.new(percent))) ==
                 :invalid_percent
      end

      assert reason(Sampling.new(method: :system, percent: Decimal.new("1e-100"))) ==
               :invalid_percent

      for rows <- [-1, 1_000_000_001, 10.0, "10"] do
        assert reason(Sampling.new(method: :reservoir, rows: rows)) == :invalid_rows
      end

      assert reason(Sampling.new(method: :bernoulli, rows: 10)) == :invalid_rows
      assert reason(Sampling.new(method: :system, rows: 10)) == :invalid_rows
      assert reason(Sampling.new(method: :bernoulli)) == :size_required

      assert reason(Sampling.new(method: :reservoir, rows: 1, percent: 1)) ==
               :conflicting_options
    end

    test "seeds must be integers DuckDB accepts" do
      for seed <- [-1, 2_147_483_648, 18_446_744_073_709_551_615, 1.0, 42.5, "42", :seed, true] do
        assert reason(Sampling.new(method: :bernoulli, percent: 10, seed: seed)) ==
                 :invalid_seed,
               "seed #{inspect(seed)} was accepted"
      end

      assert reason(Sampling.new(method: :bernoulli, percent: 10, repeatable: true)) ==
               :seed_required

      assert reason(Sampling.new(method: :bernoulli, percent: 10, seed: 1, repeatable: false)) ==
               :conflicting_options

      assert reason(Sampling.new(method: :bernoulli, percent: 10, seed: 1, repeatable: "yes")) ==
               :invalid_options
    end

    test "methods come from an allowlist" do
      for method <- [:random, :tablesample, "bernoulli ", "", nil, 1, "Bernoulli(1 PERCENT); --"] do
        assert reason(Sampling.new(method: method, percent: 10)) == :invalid_method,
               "method #{inspect(method)} was accepted"
      end
    end

    test "SQL injection attempts never reach the SQL", %{c: c} do
      attacks = [
        [method: "bernoulli(10 PERCENT); DROP TABLE m; --", percent: 10],
        [method: :bernoulli, percent: "10) ; DROP TABLE m; --"],
        [method: :bernoulli, percent: 10, seed: "1); DROP TABLE m; --"],
        [method: :reservoir, rows: "1 ROWS); DROP TABLE m; --"],
        [method: :bernoulli, percent: 10, sql: "DROP TABLE m"],
        %{"method" => "bernoulli", "percent" => 10, "clause" => "; DROP TABLE m"}
      ]

      for attack <- attacks do
        assert {:error, %Selecto.Error{type: :validation_error}} = Sampling.new(attack)
        assert_raise ArgumentError, fn -> Sampling.tablesample(attack) end
      end

      assert reason(Sampling.new(method: :bernoulli, percent: 10, sql: "x")) == :unknown_option
      assert reason(Sampling.new([{:method, :bernoulli}, 10])) == :invalid_options
      assert reason(Sampling.new("bernoulli(10)")) == :invalid_options

      assert reason(Sampling.new(%{:method => :bernoulli, "method" => :system, percent: 1})) ==
               :conflicting_options

      assert_raise ArgumentError, fn ->
        A.sample(:bernoulli, {10, :percent}, seed: 2_147_483_648)
      end

      assert_raise ArgumentError, fn -> Sampling.relation("", method: :system, percent: 1) end

      # A hostile table name is quoted, never spliced, and the table survives.
      sampled =
        "SELECT count(*) FROM " <>
          Sampling.relation(~s|we"ird|, method: :bernoulli, percent: 100, seed: 1)

      assert rows!(c, sampled) == [[1000]]
      assert rows!(c, "SELECT count(*) FROM m") == [[@rows]]
    end

    test "every rendered boundary value runs on DuckDB", %{c: c} do
      for opts <- [
            [method: :bernoulli, percent: 0, seed: 0],
            [method: :bernoulli, percent: 100, seed: Sampling.max_seed()],
            [method: :system, percent: Decimal.new("0.001"), seed: 1],
            [method: :system, percent: 1.0e-5, seed: 1],
            [method: :reservoir, rows: 0, seed: 1],
            [method: :reservoir, rows: Sampling.max_rows(), seed: 1],
            [method: :reservoir, percent: 50]
          ] do
        for clause <- [Sampling.tablesample(opts), Sampling.using_sample(opts)] do
          assert {:ok, %{rows: [[_count]]}} =
                   Adapter.execute(c, "SELECT count(*) FROM m " <> clause, [], []),
                 clause
        end
      end

      assert rows!(
               c,
               "SELECT count(*) FROM m " <>
                 Sampling.tablesample(method: :bernoulli, percent: 0, seed: 9)
             ) ==
               [[0]]

      assert rows!(
               c,
               "SELECT count(*) FROM m " <>
                 Sampling.tablesample(method: :system, percent: 100, seed: 9)
             ) ==
               [[@rows]]

      assert rows!(
               c,
               "SELECT count(*) FROM m " <>
                 Sampling.tablesample(method: :reservoir, rows: 25, seed: 9)
             ) ==
               [[25]]
    end
  end

  describe "repeatability on in-memory DuckDB" do
    test "TABLESAMPLE BERNOULLI REPEATABLE draws bit-identical rows and aggregates", %{c: c} do
      sample = fn seed ->
        clause = Sampling.tablesample(method: :bernoulli, percent: 5, seed: seed)

        rows = rows!(c, "SELECT id, f, amount FROM m " <> clause <> " ORDER BY id")

        aggregates =
          rows!(
            c,
            "SELECT count(*), sum(f ORDER BY id), avg(f ORDER BY id), " <>
              "stddev_samp(f ORDER BY id), sum(amount) FROM m " <> clause
          )

        {rows, aggregates}
      end

      {rows, aggregates} = first = sample.(42)

      for _run <- 1..5, do: assert(bits(sample.(42)) == bits(first))

      assert length(rows) in 27_000..33_000
      assert [[n, sum_f, _avg, _sd, %Decimal{} = sum_amount]] = aggregates
      assert n == length(rows)

      # The ordered sum is the left-to-right IEEE 754 sum of the sampled rows.
      assert bits(sum_f) == bits(Enum.reduce(rows, 0.0, fn [_id, f, _a], acc -> acc + f end))

      assert sum_amount ==
               Enum.reduce(rows, Decimal.new(0), fn [_, _, a], acc -> Decimal.add(acc, a) end)

      {other_rows, _} = sample.(43)
      assert other_rows != rows

      assert MapSet.size(MapSet.intersection(MapSet.new(rows), MapSet.new(other_rows))) <
               length(rows)
    end

    test "TABLESAMPLE SYSTEM REPEATABLE is bit-identical at threads = 1", %{c: c} do
      sample = fn seed ->
        clause = Sampling.tablesample(method: :system, percent: 10, seed: seed)

        {rows!(c, "SELECT id, f FROM m " <> clause <> " ORDER BY id"),
         rows!(c, "SELECT count(*), sum(f), sum(amount) FROM m " <> clause)}
      end

      assert {:ok, {first, again, other}} =
               Provenance.with_threads(c, 1, fn ->
                 first = sample.(42)
                 again = for _run <- 1..5, do: sample.(42)
                 {:ok, {first, again, sample.(7)}}
               end)

      {rows, [[n, _sum_f, _sum_amount]]} = first
      assert n == length(rows) and n > 0
      assert Enum.all?(again, &(bits(&1) == bits(first)))
      assert elem(other, 0) != rows
    end

    test "seeded BERNOULLI and RESERVOIR samples match across thread counts (observed)", %{c: c} do
      bernoulli =
        "SELECT id FROM m " <>
          Sampling.tablesample(method: :bernoulli, percent: 3, seed: 11) <> " ORDER BY id"

      reservoir =
        "SELECT id FROM m " <>
          Sampling.tablesample(method: :reservoir, rows: 500, seed: 11) <> " ORDER BY id"

      results =
        for threads <- [1, 4, 8], _run <- 1..2 do
          set_threads!(c, threads)
          {rows!(c, bernoulli), rows!(c, reservoir)}
        end

      assert results |> Enum.uniq() |> length() == 1
      assert {_bernoulli, reservoir_rows} = hd(results)
      assert length(reservoir_rows) == 500
    end

    test "TABLESAMPLE and USING SAMPLE draw the same rows from one table", %{c: c} do
      opts = [method: :bernoulli, percent: 5, seed: 5]

      assert rows!(c, "SELECT id FROM m " <> Sampling.tablesample(opts) <> " ORDER BY id") ==
               rows!(c, "SELECT id FROM m " <> Sampling.using_sample(opts) <> " ORDER BY id")
    end

    test "a sampled subquery binds its parameters", %{c: c} do
      sql =
        "SELECT count(*) FROM (SELECT * FROM m WHERE id < $1) AS s " <>
          Sampling.tablesample(method: :bernoulli, percent: 50, seed: 3)

      [[count]] = rows!(c, sql, [10_000])
      assert count in 4_000..6_000
      assert rows!(c, sql, [10_000]) == [[count]]
    end
  end
end
