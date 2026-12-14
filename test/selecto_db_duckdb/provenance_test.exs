defmodule SelectoDBDuckDB.ProvenanceTest do
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.{Adapter, Provenance}

  setup do
    {:ok, c} = Adapter.connect(database: ":memory:")
    on_exit(fn -> Adapter.disconnect(c) end)

    for sql <- [
          # id 2 is NULL, 3 NaN, 4 +Inf, 5 and 7 -Inf; 6 is -0.0, a finite value.
          "CREATE TABLE nf (id INTEGER, x DOUBLE, r FLOAT, d DECIMAL(12,2), i BIGINT, s VARCHAR)",
          "INSERT INTO nf VALUES " <>
            "(1, 1.5, 1.5, 99999999.99, 1, 'a'), " <>
            "(2, NULL, NULL, NULL, NULL, NULL), " <>
            "(3, 'nan', 'nan', 2.50, 2, 'b'), " <>
            "(4, 'inf', 'inf', 3.50, 3, 'c'), " <>
            "(5, '-inf', '-inf', 4.50, 4, 'd'), " <>
            "(6, -0.0, -0.0, 0.00, 5, 'e'), " <>
            "(7, '-inf', '-inf', 1.00, 6, 'f'), " <>
            "(8, 2.5, 2.5, NULL, NULL, NULL)",
          "CREATE TABLE m AS SELECT i AS id, " <>
            "CAST(i AS DOUBLE) * CAST(0.7071067811865476 AS DOUBLE) * " <>
            "(CASE WHEN i % 3 = 0 THEN CAST(1e12 AS DOUBLE) ELSE CAST(1e-6 AS DOUBLE) END) AS f " <>
            "FROM range(600000) t(i)",
          ~s|CREATE TABLE "x""; DROP TABLE nf; --" ("v""; --" DOUBLE)|,
          ~s|INSERT INTO "x""; DROP TABLE nf; --" VALUES (1.0), ('nan'), (NULL)|
        ] do
      assert {:ok, _} = Adapter.execute(c, sql, [], [])
    end

    %{c: c}
  end

  defp reason(result) do
    assert {:error, %Selecto.Error{type: :validation_error, details: %{reason: reason}}} = result
    reason
  end

  defp bits(term), do: :erlang.term_to_binary(term)

  describe "NULL, NaN and infinities" do
    test "are counted distinctly for DOUBLE and FLOAT", %{c: c} do
      for column <- ["x", "r"] do
        assert {:ok, p} = Provenance.collect(c, "nf", column)

        assert p.row_count == 8
        assert p.null_count == 1
        assert p.non_finite == %{nan: 1, positive_infinity: 1, negative_infinity: 2}
        assert p.non_finite_count == 4
        # 1.5, -0.0 and 2.5 are the finite values.
        assert p.sample_size == 3
        assert p.degrees_of_freedom == 2
        assert p.statistics.sum == 4.0
        assert p.statistics.mean == 4.0 / 3
        assert_in_delta p.statistics.variance, 19 / 12, 1.0e-15
      end

      assert {:ok, %{value_type: "DOUBLE"}} = Provenance.collect(c, "nf", "x")
      assert {:ok, %{value_type: "FLOAT"}} = Provenance.collect(c, "nf", :r)
    end

    test "integers and DECIMALs hold none; other types are not measured", %{c: c} do
      for column <- ["d", "i"] do
        assert {:ok, p} = Provenance.collect(c, "nf", column)
        assert p.null_count == 2
        assert p.non_finite == %{nan: 0, positive_infinity: 0, negative_infinity: 0}
        assert p.non_finite_count == 0
        assert p.sample_size == 6
      end

      assert {:ok, p} = Provenance.collect(c, "nf", "s")
      assert p.value_type == "VARCHAR"
      assert p.non_finite == nil and p.non_finite_count == nil
      assert {p.sample_size, p.null_count, p.statistics} == {6, 2, %{}}
      assert p.parallel_determinism.aggregate_strategy == :counts_only
      assert p.parallel_determinism.bit_reproducible
    end

    test "only NULL is NULL: NaN and infinities are non-NULL values", %{c: c} do
      assert {:ok, p} =
               Provenance.collect(
                 c,
                 {:query,
                  "SELECT CAST(v AS DOUBLE) AS v FROM " <>
                    "(VALUES ('1.25'), ('nan'), ('inf'), ('-inf'), (NULL), ('7')) t(v) " <>
                    "WHERE v IS DISTINCT FROM $1", ["7"]},
                 "v"
               )

      assert {p.row_count, p.null_count, p.non_finite_count, p.sample_size} == {5, 1, 3, 1}
      assert p.non_finite == %{nan: 1, positive_infinity: 1, negative_infinity: 1}
      assert p.statistics.sum == 1.25
      # One finite value: the sample variance is undefined, the population one 0.
      assert p.statistics.variance == nil
      assert p.degrees_of_freedom == 0
    end
  end

  describe "estimators" do
    test "n - 1 and n degrees of freedom select var_samp and var_pop", %{c: c} do
      assert {:ok, sample} = Provenance.collect(c, "nf", "x")
      assert {:ok, population} = Provenance.collect(c, "nf", "x", estimator: :population_n)

      assert sample.estimator == :sample_n_minus_1
      assert population.estimator == :population_n
      assert {sample.degrees_of_freedom, population.degrees_of_freedom} == {2, 3}
      assert_in_delta sample.statistics.variance, 19 / 12, 1.0e-15
      assert_in_delta population.statistics.variance, 19 / 18, 1.0e-15
      assert population.statistics.stddev == :math.sqrt(population.statistics.variance)
      assert sample.statement =~ "var_samp("
      assert population.statement =~ "var_pop("
    end
  end

  describe "precision modes and parallel determinism" do
    test ":ordered aggregates are bit-identical at any thread count", %{c: c} do
      runs =
        for threads <- [1, 4, 8], _run <- 1..3 do
          assert {:ok, p} =
                   Provenance.collect(c, "m", "f",
                     precision_mode: :ordered,
                     order_by: ["id"],
                     threads: threads,
                     require_bit_reproducible: true
                   )

          assert p.parallel_determinism.aggregate_strategy == :ordered_aggregate
          assert p.parallel_determinism.threads == threads
          p.statistics
        end

      assert runs |> Enum.map(&bits/1) |> Enum.uniq() |> length() == 1

      # The ordered sum is the left-to-right IEEE 754 sum in id order.
      assert {:ok, %{rows: rows}} = Adapter.execute(c, "SELECT f FROM m ORDER BY id", [], [])
      expected = Enum.reduce(rows, 0.0, fn [f], acc -> acc + f end)
      assert bits(hd(runs).sum) == bits(expected)
    end

    test ":decimal accumulation is exact and bit-identical at any thread count", %{c: c} do
      runs =
        for threads <- [1, 8], _run <- 1..2 do
          assert {:ok, p} =
                   Provenance.collect(c, "nf", "d",
                     precision_mode: :decimal,
                     threads: threads,
                     require_bit_reproducible: true
                   )

          p
        end

      assert runs |> Enum.map(&bits(&1.statistics)) |> Enum.uniq() |> length() == 1

      p = hd(runs)
      assert p.statistics.sum == Decimal.new("100000011.49")
      # 100000011.49 / 6 to 34 significant digits, ties to even.
      assert p.statistics.mean == Decimal.new("16666668.58166666666666666666666667")
      assert p.parallel_determinism.aggregate_strategy == :decimal_accumulation

      assert p.rounding_policy == %{
               arithmetic: :decimal,
               input_cast: "DECIMAL(38,2)",
               input_rounding: :exact,
               sum: :exact,
               mean_rounding: :half_even,
               mean_significant_digits: 34
             }

      assert {:ok, %{statistics: %{mean: mean}}} =
               Provenance.collect(c, "nf", "d",
                 precision_mode: :decimal,
                 significant_digits: 5,
                 rounding: :up
               )

      assert mean == Decimal.new("1.6667E+7")
    end

    test ":decimal over a DOUBLE column skips NaN and infinities and states its cast", %{c: c} do
      assert {:ok, p} =
               Provenance.collect(c, "m", "f",
                 precision_mode: :decimal,
                 decimal_scale: 3,
                 threads: 4
               )

      assert p.rounding_policy.input_cast == "DECIMAL(38,3)"
      assert p.rounding_policy.input_rounding == :half_away_from_zero
      assert %Decimal{} = p.statistics.sum
      assert p.parallel_determinism.bit_reproducible

      assert {:ok, %{statistics: %{sum: sum}, sample_size: 3}} =
               Provenance.collect(c, "nf", "x", precision_mode: :decimal)

      assert sum == Decimal.new("4.0000000000")
    end

    test ":float is reported reproducible only on one thread", %{c: c} do
      assert {:ok, parallel} = Provenance.collect(c, "m", "f", threads: 8)

      assert parallel.parallel_determinism == %{
               threads: 8,
               aggregate_strategy: :parallel_float,
               aggregates: :not_guaranteed,
               sampling: :none,
               bit_reproducible: false
             }

      single =
        for _run <- 1..3 do
          assert {:ok, p} =
                   Provenance.collect(c, "m", "f", threads: 1, require_bit_reproducible: true)

          assert p.parallel_determinism.aggregate_strategy == :single_thread
          p.statistics
        end

      assert single |> Enum.map(&bits/1) |> Enum.uniq() |> length() == 1
      assert parallel.rounding_policy == %{arithmetic: :ieee754_binary64, rounding: :half_even}

      assert reason(Provenance.collect(c, "m", "f", threads: 8, require_bit_reproducible: true)) ==
               :not_bit_reproducible
    end

    test "with_threads restores the previous setting, also after a raise", %{c: c} do
      assert {:ok, before} = Provenance.current_threads(c)
      assert Provenance.with_threads(c, 2, fn -> Provenance.current_threads(c) end) == {:ok, 2}
      assert Provenance.current_threads(c) == {:ok, before}

      assert_raise RuntimeError, fn -> Provenance.with_threads(c, 3, fn -> raise "boom" end) end
      assert Provenance.current_threads(c) == {:ok, before}

      assert reason(Provenance.with_threads(c, 0, fn -> :never end)) == :invalid_option
    end
  end

  describe "sampling provenance" do
    test "records the sample and repeats it bit for bit", %{c: c} do
      opts = [
        sample: [method: :bernoulli, percent: 10, seed: 42],
        precision_mode: :ordered,
        order_by: [{"id", :asc}],
        threads: 1,
        require_bit_reproducible: true
      ]

      assert {:ok, p} = Provenance.collect(c, "m", "f", opts)

      assert p.sampling == %{
               method: :bernoulli,
               percent: 10,
               rows: nil,
               seed: 42,
               repeatable: true,
               clause: "TABLESAMPLE bernoulli(10 PERCENT) REPEATABLE (42)"
             }

      assert p.parallel_determinism.sampling == :guaranteed
      assert p.statement =~ ~s|FROM "m" TABLESAMPLE bernoulli(10 PERCENT) REPEATABLE (42)|
      assert p.row_count in 55_000..65_000

      for _run <- 1..3 do
        assert {:ok, again} = Provenance.collect(c, "m", "f", opts)
        assert bits(Map.from_struct(again)) == bits(Map.from_struct(p))
      end

      assert {:ok, other} =
               Provenance.collect(
                 c,
                 "m",
                 "f",
                 Keyword.put(opts, :sample, method: :bernoulli, percent: 10, seed: 43)
               )

      assert other.row_count != p.row_count or bits(other.statistics) != bits(p.statistics)
    end

    test "classifies each sample's determinism", %{c: c} do
      verdict = fn sample, threads ->
        assert {:ok, p} =
                 Provenance.collect(c, "m", "f", sample: sample, threads: threads, statistics: [])

        {p.parallel_determinism.sampling, p.parallel_determinism.bit_reproducible}
      end

      assert verdict.([method: :system, percent: 10, seed: 1], 1) == {:guaranteed, true}
      assert verdict.([method: :system, percent: 10, seed: 1], 8) == {:not_guaranteed, false}
      assert verdict.([method: :bernoulli, percent: 10, seed: 1], 8) == {:observed, false}
      assert verdict.([method: :reservoir, rows: 10, seed: 1], 8) == {:observed, false}
      assert verdict.([method: :bernoulli, percent: 10], 1) == {:not_guaranteed, false}

      assert reason(
               Provenance.collect(c, "m", "f",
                 sample: [method: :system, percent: 10, seed: 1],
                 precision_mode: :ordered,
                 order_by: ["id"],
                 threads: 8,
                 require_bit_reproducible: true
               )
             ) == :not_bit_reproducible
    end

    test "samples a parameterized read query", %{c: c} do
      source = {:query, "SELECT id, f FROM m WHERE id < $1", [100_000]}
      opts = [sample: [method: :reservoir, rows: 1_000, seed: 9], threads: 1]

      assert {:ok, p} = Provenance.collect(c, source, "f", opts)
      assert p.row_count == 1_000
      assert p.sampling.rows == 1_000
      assert {:ok, ^p} = Provenance.collect(c, source, "f", opts)
    end
  end

  describe "validation" do
    test "names are quoted, never spliced", %{c: c} do
      assert {:ok, p} = Provenance.collect(c, ~s|x"; DROP TABLE nf; --|, ~s|v"; --|)
      assert {p.row_count, p.null_count, p.non_finite_count, p.sample_size} == {3, 1, 1, 1}
      assert {:ok, %{rows: [[8]]}} = Adapter.execute(c, "SELECT count(*) FROM nf", [], [])

      assert reason(Provenance.collect(c, "nf", "")) == :invalid_name
      assert reason(Provenance.collect(c, "nf", nil)) == :invalid_name
      assert reason(Provenance.collect(c, "nf", "x\0y")) == :invalid_name
      assert reason(Provenance.collect(c, {"main", 1}, "x")) == :invalid_name
      assert {:error, _missing} = Provenance.collect(c, "nf", "no_such_column")
    end

    test "sources must be one read query", %{c: c} do
      for sql <- ["DELETE FROM nf", "SELECT 1; DROP TABLE nf", "DROP TABLE nf"] do
        assert reason(Provenance.collect(c, {:query, sql, []}, "x")) == :invalid_query
      end

      assert {:ok, %{rows: [[8]]}} = Adapter.execute(c, "SELECT count(*) FROM nf", [], [])
    end

    test "options are strict", %{c: c} do
      refusals = [
        {[estimator: :bessel], :invalid_option},
        {[precision_mode: :quad], :invalid_option},
        {[precision_mode: :ordered], :order_by_required},
        {[precision_mode: :ordered, order_by: []], :order_by_required},
        {[precision_mode: :ordered, order_by: [{"id", :sideways}]], :invalid_option},
        {[precision_mode: :ordered, order_by: [""]], :invalid_name},
        {[order_by: ["id"]], :conflicting_options},
        {[precision_mode: :decimal, statistics: [:variance]], :unsupported_statistic},
        {[statistics: [:median]], :invalid_option},
        {[statistics: :sum], :invalid_option},
        {[decimal_scale: 39], :invalid_option},
        {[significant_digits: 0], :invalid_option},
        {[rounding: :banker], :invalid_option},
        {[threads: 0], :invalid_option},
        {[threads: "1"], :invalid_option},
        {[require_bit_reproducible: "yes"], :invalid_option},
        {[sample: [method: :bernoulli, percent: 101]], :invalid_percent},
        {[sample: [method: :bernoulli, percent: 1, seed: "1; DROP TABLE nf"]], :invalid_seed},
        {[sql: "DROP TABLE nf"], :unknown_option}
      ]

      for {opts, expected} <- refusals do
        assert reason(Provenance.collect(c, "nf", "x", opts)) == expected, inspect(opts)
      end

      assert reason(Provenance.collect(c, "nf", "s", statistics: [:sum])) ==
               :unsupported_statistic

      assert reason(Provenance.collect(c, "nf", "x", [:threads])) == :invalid_options
    end
  end

  describe "build/1" do
    test "assembles an envelope from external counts" do
      assert {:ok, p} =
               Provenance.build(
                 column: "x",
                 sample_size: 3,
                 null_count: 1,
                 non_finite: %{nan: 1, positive_infinity: 1, negative_infinity: 2},
                 estimator: :population_n,
                 sampling: [method: :system, percent: 10, seed: 3],
                 precision_mode: :ordered,
                 threads: 1,
                 statistics: %{mean: 1.0}
               )

      assert p.non_finite_count == 4
      assert p.degrees_of_freedom == 3
      assert p.sampling.clause == "TABLESAMPLE system(10 PERCENT) REPEATABLE (3)"
      assert p.parallel_determinism.bit_reproducible
      assert p.schema == "selecto.statistical_provenance.v1"
      assert Provenance.to_map(p).sample_size == 3

      assert {:ok, unknown} =
               Provenance.build(
                 sample_size: 1,
                 null_count: 0,
                 non_finite_count: 2,
                 statistics: %{sum: 1.0}
               )

      assert {unknown.non_finite, unknown.non_finite_count} == {nil, 2}
      assert unknown.parallel_determinism.aggregates == :not_guaranteed
      refute unknown.parallel_determinism.bit_reproducible
    end

    test "refuses malformed measurements" do
      base = [sample_size: 1, null_count: 0, non_finite_count: 0]

      for {opts, expected} <- [
            {Keyword.delete(base, :sample_size), :missing_option},
            {Keyword.delete(base, :non_finite_count), :missing_option},
            {Keyword.put(base, :sample_size, -1), :invalid_option},
            {Keyword.put(base, :null_count, 1.0), :invalid_option},
            {Keyword.put(base, :non_finite, %{nan: 0, positive_infinity: 0, negative_infinity: 0}),
             :conflicting_options},
            {[
               sample_size: 1,
               null_count: 0,
               non_finite: %{nan: -1, positive_infinity: 0, negative_infinity: 0}
             ], :invalid_option},
            {Keyword.put(base, :estimator, :n), :invalid_option},
            {Keyword.put(base, :statistics, %{median: 1}), :invalid_option},
            {Keyword.put(base, :sampling, method: :system, percent: 200), :invalid_percent},
            {Keyword.put(base, :bogus, 1), :unknown_option}
          ] do
        assert reason(Provenance.build(opts)) == expected, inspect(opts)
      end
    end
  end
end
