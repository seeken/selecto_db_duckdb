defmodule SelectoDBDuckDB.Provenance do
  @moduledoc """
  Opt-in statistical provenance for DuckDB aggregates.

  `collect/4` measures one column of a table or read query (optionally
  sampled with `TABLESAMPLE ... REPEATABLE`) in a single statement and
  returns a `%SelectoDBDuckDB.Provenance{}` envelope that says what the
  numbers were computed from and how:

    * `row_count`: rows the aggregate saw (after sampling);
    * `sample_size` (`n`): finite, non-NULL values, the values the
      statistics are computed over;
    * `null_count`;
    * `non_finite_count` and `non_finite` (`nan`, `positive_infinity`,
      `negative_infinity`), counted separately from NULL. FLOAT and DOUBLE
      columns can hold them; integer and DECIMAL columns cannot (all zero);
      for other types they are `nil` (not measured);
    * `estimator`: `:sample_n_minus_1` (`var_samp`/`stddev_samp`, `n - 1`
      degrees of freedom, the default) or `:population_n`
      (`var_pop`/`stddev_pop`, `n`), with `degrees_of_freedom`;
    * `sampling`: `method`, `percent` / `rows`, `seed`, `repeatable` and the
      rendered `clause`, or `nil` for an unsampled source;
    * `precision_mode`, `rounding_policy` and `parallel_determinism` (below);
    * `statistics`: `sum`, `mean`, `variance`, `stddev` as requested;
    * `engine` (DuckDB's version), `column`, `value_type` and the
      `statement` that ran.

  `build/1` assembles the same envelope from counts computed elsewhere.

      {:ok, p} =
        Provenance.collect(conn, "readings", "value",
          sample: [method: :bernoulli, percent: 10, seed: 42],
          precision_mode: :ordered, order_by: ["id"], threads: 1,
          require_bit_reproducible: true)

      p.sample_size        #=> 50_112
      p.non_finite         #=> %{nan: 3, positive_infinity: 1, negative_infinity: 0}
      p.statistics.stddev  #=> 12.034...
      p.parallel_determinism.bit_reproducible  #=> true

  ## Floating-point determinism

  DuckDB aggregates a FLOAT or DOUBLE column in parallel, and the order in
  which threads' partial sums combine changes from run to run, so `sum`,
  `avg`, `var_samp` and `stddev_samp` of the same rows can differ in their
  last bits between runs (measured on DuckDB 1.4.4 at 4 and 8 threads).
  Three opt-in guards make an aggregate bit-reproducible:

    * `precision_mode: :ordered` with `order_by:` renders ordered aggregates,
      `sum(x ORDER BY id)`, which DuckDB feeds in that order whatever the
      thread count. `order_by` must be a total order (end it with a unique
      key): rows that tie may be fed in either order.
    * `precision_mode: :decimal` accumulates `CAST(x AS DECIMAL(38, s))`,
      which is exact integer arithmetic and so independent of order. `s` is
      the column's scale (0 for integers) or `:decimal_scale` (default 10)
      for FLOAT and DOUBLE, whose values DuckDB rounds half away from zero
      into it. The mean is the exact sum divided by `n` in `Decimal`, with
      `:significant_digits` (default 34) and `:rounding` (default
      `:half_even`). Variance and standard deviation are not offered in this
      mode; use `:ordered`.
    * `threads: 1` runs the statement under `with_threads/3` (`SET threads =
      1`, restored afterwards), so even the default `precision_mode:
      :float` aggregates in one fixed order.

  `parallel_determinism` reports the thread count, the `aggregate_strategy`
  (`:parallel_float`, `:single_thread`, `:ordered_aggregate`,
  `:decimal_accumulation` or `:counts_only`), whether the aggregates and
  the sample are `:guaranteed`, `:observed` or `:not_guaranteed` to repeat
  (see `SelectoDBDuckDB.Sampling.determinism/2`; `:none` when the source
  is not sampled), and `bit_reproducible`, true only when the aggregates
  are guaranteed and the sample is guaranteed or absent. With `require_bit_reproducible: true`
  `collect/4` refuses (`:not_bit_reproducible`) before running anything
  unless that holds.

  Counts are exact integers in every mode; they repeat whenever the sample
  does.
  """

  alias SelectoDBDuckDB.{Adapter, Sampling, SQLText}

  defstruct schema: "selecto.statistical_provenance.v1",
            column: nil,
            value_type: nil,
            row_count: nil,
            sample_size: nil,
            null_count: nil,
            non_finite_count: nil,
            non_finite: nil,
            estimator: :sample_n_minus_1,
            degrees_of_freedom: nil,
            sampling: nil,
            precision_mode: :float,
            rounding_policy: nil,
            parallel_determinism: nil,
            statistics: %{},
            engine: nil,
            statement: nil

  @type t :: %__MODULE__{}

  @estimators [:sample_n_minus_1, :population_n]
  @precision_modes [:float, :ordered, :decimal]
  @statistics [:sum, :mean, :variance, :stddev]
  @decimal_statistics [:sum, :mean]
  @roundings [:down, :half_up, :half_even, :ceiling, :floor, :half_down, :up]
  @source_alias "selecto_provenance_source"

  @float_types ~w(FLOAT DOUBLE REAL FLOAT4 FLOAT8)
  @integer_types ~w(TINYINT SMALLINT INTEGER BIGINT HUGEINT UTINYINT USMALLINT UINTEGER UBIGINT UHUGEINT)

  @collect_options [
    :sample,
    :estimator,
    :precision_mode,
    :order_by,
    :decimal_scale,
    :significant_digits,
    :rounding,
    :statistics,
    :threads,
    :require_bit_reproducible
  ]

  @build_options [
    :column,
    :value_type,
    :row_count,
    :sample_size,
    :null_count,
    :non_finite,
    :non_finite_count,
    :estimator,
    :sampling,
    :precision_mode,
    :decimal_scale,
    :significant_digits,
    :rounding,
    :threads,
    :statistics,
    :engine,
    :statement
  ]

  @doc """
  Measures `column` of `source` and returns `{:ok, %Provenance{}}`.

  `source` is a table, `"name"` or `{"schema", "name"}`, or a read query
  `{:query, sql, params}` (one SELECT/WITH/... statement, run with its
  parameters as a subquery).

  Options:

    * `:sample`: sampling options (see `SelectoDBDuckDB.Sampling`),
      rendered as `TABLESAMPLE` on the source;
    * `:estimator`: `:sample_n_minus_1` (default) or `:population_n`;
    * `:precision_mode`: `:float` (default), `:ordered` or `:decimal`;
    * `:order_by`: columns or `{column, :asc | :desc}`, required by and
      only allowed with `:ordered`;
    * `:decimal_scale` (0..38, default 10), `:significant_digits` (1..100,
      default 34: IEEE 754 decimal128 precision and `Decimal`'s default
      parse limit) and `:rounding` (a `Decimal` rounding mode, default
      `:half_even`) for `:decimal`;
    * `:statistics`: a list of `:sum`, `:mean`, `:variance`, `:stddev`.
      Defaults to all four (`:sum` and `:mean` for `:decimal`) on a numeric
      column and none on any other;
    * `:threads`: a positive integer to run under `with_threads/3`;
    * `:require_bit_reproducible`: refuse unless the result is guaranteed
      to repeat bit for bit.

  Invalid options, names and sources are refused with a validation error
  whose `details.reason` names the cause; DuckDB errors are returned as
  `{:error, reason}`.
  """
  def collect(connection, source, column, opts \\ []) do
    with {:ok, opts} <- collect_options(opts),
         {:ok, sampling} <- sampling(Keyword.get(opts, :sample)),
         {:ok, from, params} <- from_clause(source, sampling),
         {:ok, column_sql} <- column_name(column) do
      case Keyword.get(opts, :threads) do
        nil ->
          measure(connection, from, params, column, column_sql, sampling, opts)

        threads ->
          with_threads(connection, threads, fn ->
            measure(connection, from, params, column, column_sql, sampling, opts)
          end)
      end
    end
  end

  @doc """
  Builds an envelope from measurements taken elsewhere.

  Required: `:sample_size`, `:null_count` and either `:non_finite`
  (`%{nan:, positive_infinity:, negative_infinity:}`) or
  `:non_finite_count`, all non-negative integers (or `nil` for
  not-measured non-finite counts). Optional: `:estimator`,
  `:precision_mode`, `:sampling` (sampling options or a `%Sampling{}`),
  `:threads` (the thread count the measurement ran with; without it a
  `:float` aggregate and any sample are reported `:not_guaranteed`),
  `:decimal_scale`, `:significant_digits`, `:rounding`,
  `:row_count`, `:column`, `:value_type`, `:statistics` (a map), `:engine`
  and `:statement`.
  """
  def build(opts) do
    with {:ok, opts} <- known_options(opts, @build_options),
         {:ok, sample_size} <- count(opts, :sample_size, true),
         {:ok, null_count} <- count(opts, :null_count, true),
         {:ok, row_count} <- count(opts, :row_count, false),
         {:ok, {non_finite, non_finite_count}} <- non_finite(opts),
         {:ok, estimator} <- estimator(Keyword.get(opts, :estimator, :sample_n_minus_1)),
         {:ok, mode} <- precision_mode(Keyword.get(opts, :precision_mode, :float)),
         {:ok, sampling} <- sampling(Keyword.get(opts, :sampling)),
         {:ok, threads} <- optional_threads(Keyword.get(opts, :threads)),
         {:ok, rounding} <- rounding_options(opts),
         {:ok, statistics} <- statistics_map(Keyword.get(opts, :statistics, %{})) do
      strategy =
        if statistics == %{}, do: :counts_only, else: aggregate_strategy(mode, threads)

      {:ok,
       envelope(%{
         column: Keyword.get(opts, :column),
         value_type: Keyword.get(opts, :value_type),
         row_count: row_count,
         sample_size: sample_size,
         null_count: null_count,
         non_finite: non_finite,
         non_finite_count: non_finite_count,
         estimator: estimator,
         sampling: sampling,
         precision_mode: mode,
         rounding: Map.merge(rounding, %{input_cast: nil, input_rounding: nil}),
         threads: threads,
         strategy: strategy,
         statistics: statistics,
         engine: Keyword.get(opts, :engine),
         statement: Keyword.get(opts, :statement)
       })}
    end
  end

  @doc """
  Runs `fun` with DuckDB's `threads` setting at `threads`, then restores the
  previous setting (also when `fun` raises or throws).

  `threads` is a setting of the database instance, not of one connection:
  every connection to the same database sees it while `fun` runs. Each
  `Adapter.connect(database: ":memory:")` opens its own instance.
  """
  def with_threads(connection, threads, fun) when is_function(fun, 0) do
    with {:ok, threads} <- positive_threads(threads),
         {:ok, previous} <- current_threads(connection),
         {:ok, _} <- set_threads(connection, threads) do
      try do
        fun.()
      after
        set_threads(connection, previous)
      end
    end
  end

  @doc "DuckDB's current `threads` setting."
  def current_threads(connection) do
    case Adapter.execute(
           connection,
           "SELECT CAST(current_setting('threads') AS BIGINT)",
           [],
           []
         ) do
      {:ok, %{rows: [[threads]]}} when is_integer(threads) -> {:ok, threads}
      {:ok, other} -> {:error, {:unexpected_duckdb_result, other}}
      {:error, _reason} = error -> error
    end
  end

  @doc "The envelope as a plain map."
  def to_map(%__MODULE__{} = provenance), do: Map.from_struct(provenance)

  ## Measuring

  defp measure(connection, from, params, column, column_sql, sampling, opts) do
    with {:ok, value_type} <- describe(connection, column_sql, from, params),
         class = value_class(value_type),
         {:ok, plan} <- plan(class, value_type, opts),
         {:ok, threads} <- current_threads(connection),
         determinism = determinism(plan.strategy_for.(threads), sampling, threads),
         :ok <- require_reproducible(opts, determinism),
         sql = statement(column_sql, from, class, plan),
         {:ok, %{rows: [row]}} <- Adapter.execute(connection, sql, params, []),
         {:ok, version} <- engine_version(connection) do
      [rows, non_null, nan, pos_inf, neg_inf | values] = row
      non_finite = non_finite_counts(class, nan, pos_inf, neg_inf)
      non_finite_total = non_finite_total(non_finite)
      n = non_null - (non_finite_total || 0)

      {:ok,
       envelope(%{
         column: column_label(column),
         value_type: value_type,
         row_count: rows,
         sample_size: n,
         null_count: rows - non_null,
         non_finite: non_finite,
         non_finite_count: non_finite_total,
         estimator: plan.estimator,
         sampling: sampling,
         precision_mode: plan.mode,
         rounding: plan.rounding,
         threads: threads,
         strategy: plan.strategy_for.(threads),
         statistics: statistics_values(plan, values, n),
         engine: %{name: :duckdb, version: version},
         statement: sql
       })}
    end
  end

  defp describe(connection, column_sql, from, params) do
    case Adapter.execute(
           connection,
           "DESCRIBE SELECT " <> column_sql <> " FROM " <> from,
           params,
           []
         ) do
      {:ok, %{rows: [[_name, type | _rest]]}} when is_binary(type) -> {:ok, type}
      {:ok, other} -> {:error, {:unexpected_duckdb_result, other}}
      {:error, _reason} = error -> error
    end
  end

  defp engine_version(connection) do
    case Adapter.execute(connection, "SELECT version()", [], []) do
      {:ok, %{rows: [[version]]}} -> {:ok, version}
      {:ok, other} -> {:error, {:unexpected_duckdb_result, other}}
      {:error, _reason} = error -> error
    end
  end

  defp value_class(type) do
    cond do
      type in @float_types -> :float
      type in @integer_types -> :integer
      match?({:ok, {:decimal, _, _}}, SelectoDBDuckDB.TypeText.parse(type)) -> :decimal
      true -> :other
    end
  end

  defp plan(class, value_type, opts) do
    with {:ok, estimator} <- estimator(Keyword.get(opts, :estimator, :sample_n_minus_1)),
         {:ok, mode} <- precision_mode(Keyword.get(opts, :precision_mode, :float)),
         {:ok, order_by} <- order_by(mode, Keyword.get(opts, :order_by)),
         {:ok, statistics} <- statistics_list(class, mode, Keyword.fetch(opts, :statistics)),
         {:ok, rounding} <- rounding_options(opts),
         {:ok, input_cast} <- input_cast(class, value_type, mode, rounding) do
      strategy_for =
        if statistics == [],
          do: fn _threads -> :counts_only end,
          else: &aggregate_strategy(mode, &1)

      {:ok,
       %{
         estimator: estimator,
         mode: mode,
         order_by: order_by,
         statistics: statistics,
         rounding:
           Map.merge(rounding, %{input_cast: input_cast, input_rounding: input_rounding(class)}),
         input_cast: input_cast,
         strategy_for: strategy_for
       }}
    end
  end

  defp statement(column_sql, from, class, plan) do
    counts = [
      "count(*)",
      "count(" <> column_sql <> ")",
      non_finite_count_sql(class, column_sql, "isnan(" <> column_sql <> ")"),
      non_finite_count_sql(
        class,
        column_sql,
        "isinf(" <> column_sql <> ") AND " <> column_sql <> " > 0"
      ),
      non_finite_count_sql(
        class,
        column_sql,
        "isinf(" <> column_sql <> ") AND " <> column_sql <> " < 0"
      )
    ]

    finite =
      if class == :float,
        do: "isfinite(" <> column_sql <> ")",
        else: column_sql <> " IS NOT NULL"

    # DuckDB casts every row before FILTER drops any, and NaN or an infinity
    # cannot become a DECIMAL, so non-finite values are nulled first.
    input =
      if class == :float,
        do: "CASE WHEN " <> finite <> " THEN " <> column_sql <> " END",
        else: column_sql

    value = "CAST(" <> input <> " AS " <> (plan.input_cast || "DOUBLE") <> ")"

    order =
      case plan.order_by do
        [] -> ""
        terms -> " ORDER BY " <> Enum.join(terms, ", ")
      end

    aggregates =
      plan
      |> sql_statistics()
      |> Enum.map(fn statistic ->
        function(statistic, plan.estimator) <>
          "(" <> value <> order <> ") FILTER (WHERE " <> finite <> ")"
      end)

    "SELECT " <> Enum.join(counts ++ aggregates, ", ") <> " FROM " <> from
  end

  defp non_finite_count_sql(:float, _column, condition),
    do: "count(*) FILTER (WHERE " <> condition <> ")"

  defp non_finite_count_sql(_class, _column, _condition), do: "0"

  defp function(:sum, _estimator), do: "sum"
  defp function(:mean, _estimator), do: "avg"
  defp function(:variance, :sample_n_minus_1), do: "var_samp"
  defp function(:variance, :population_n), do: "var_pop"
  defp function(:stddev, :sample_n_minus_1), do: "stddev_samp"
  defp function(:stddev, :population_n), do: "stddev_pop"

  defp non_finite_counts(:other, _nan, _pos, _neg), do: nil

  defp non_finite_counts(_class, nan, pos, neg),
    do: %{nan: nan, positive_infinity: pos, negative_infinity: neg}

  # :decimal sums exactly in DuckDB and divides by n here; other modes run
  # each statistic as its own aggregate.
  defp sql_statistics(%{mode: :decimal, statistics: []}), do: []
  defp sql_statistics(%{mode: :decimal}), do: [:sum]
  defp sql_statistics(plan), do: plan.statistics

  defp statistics_values(%{mode: :decimal, statistics: []}, _values, _n), do: %{}

  defp statistics_values(%{mode: :decimal} = plan, [sum], n) do
    Map.new(plan.statistics, fn
      :sum -> {:sum, sum}
      :mean -> {:mean, decimal_mean(sum, n, plan.rounding)}
    end)
  end

  defp statistics_values(plan, values, _n), do: Map.new(Enum.zip(plan.statistics, values))

  defp decimal_mean(nil, _n, _rounding), do: nil
  defp decimal_mean(_sum, 0, _rounding), do: nil

  defp decimal_mean(%Decimal{} = sum, n, rounding) do
    context = %Decimal.Context{
      precision: rounding.significant_digits,
      rounding: rounding.rounding
    }

    Decimal.Context.with(context, fn -> Decimal.div(sum, n) end)
  end

  ## Envelope

  defp envelope(fields) do
    %__MODULE__{
      column: fields.column,
      value_type: fields.value_type,
      row_count: fields.row_count,
      sample_size: fields.sample_size,
      null_count: fields.null_count,
      non_finite_count: fields.non_finite_count,
      non_finite: fields.non_finite,
      estimator: fields.estimator,
      degrees_of_freedom: degrees_of_freedom(fields.estimator, fields.sample_size),
      sampling: fields.sampling && Sampling.to_map(fields.sampling),
      precision_mode: fields.precision_mode,
      rounding_policy: rounding_policy(fields.precision_mode, fields.rounding),
      parallel_determinism: determinism(fields.strategy, fields.sampling, fields.threads),
      statistics: fields.statistics,
      engine: fields.engine,
      statement: fields.statement
    }
  end

  defp non_finite_total(nil), do: nil
  defp non_finite_total(%{nan: a, positive_infinity: b, negative_infinity: c}), do: a + b + c

  defp degrees_of_freedom(:sample_n_minus_1, n), do: max(n - 1, 0)
  defp degrees_of_freedom(:population_n, n), do: n

  defp rounding_policy(:decimal, rounding) do
    %{
      arithmetic: :decimal,
      input_cast: rounding.input_cast,
      input_rounding: rounding.input_rounding,
      sum: :exact,
      mean_rounding: rounding.rounding,
      mean_significant_digits: rounding.significant_digits
    }
  end

  defp rounding_policy(_mode, _rounding),
    do: %{arithmetic: :ieee754_binary64, rounding: :half_even}

  defp aggregate_strategy(:ordered, _threads), do: :ordered_aggregate
  defp aggregate_strategy(:decimal, _threads), do: :decimal_accumulation
  defp aggregate_strategy(:float, 1), do: :single_thread
  defp aggregate_strategy(:float, _threads), do: :parallel_float

  defp determinism(strategy, sampling, threads) do
    aggregates =
      if strategy in [:counts_only, :single_thread, :ordered_aggregate, :decimal_accumulation],
        do: :guaranteed,
        else: :not_guaranteed

    sampling =
      cond do
        sampling == nil -> :none
        threads == nil -> :not_guaranteed
        true -> Sampling.determinism(sampling, threads)
      end

    %{
      threads: threads,
      aggregate_strategy: strategy,
      aggregates: aggregates,
      sampling: sampling,
      bit_reproducible: aggregates == :guaranteed and sampling in [:none, :guaranteed]
    }
  end

  defp require_reproducible(opts, determinism) do
    if Keyword.get(opts, :require_bit_reproducible, false) and not determinism.bit_reproducible do
      refused(
        :not_bit_reproducible,
        "the aggregate is not guaranteed to repeat bit for bit " <>
          "(aggregates #{determinism.aggregates}, sampling #{determinism.sampling} " <>
          "at #{determinism.threads} threads); use precision_mode :ordered or :decimal, " <>
          "a seeded sample and threads: 1",
        %{parallel_determinism: determinism}
      )
    else
      :ok
    end
  end

  ## Options

  defp collect_options(opts) do
    with {:ok, opts} <- known_options(opts, @collect_options) do
      case Keyword.get(opts, :require_bit_reproducible, false) do
        flag when is_boolean(flag) -> {:ok, opts}
        other -> invalid_option(:require_bit_reproducible, other)
      end
    end
  end

  defp known_options(opts, allowed) when is_list(opts) do
    cond do
      not Keyword.keyword?(opts) ->
        refused(:invalid_options, "expected a keyword list of options")

      key = Enum.find(Keyword.keys(opts), &(&1 not in allowed)) ->
        refused(:unknown_option, "unknown provenance option #{inspect(key)}")

      true ->
        {:ok, opts}
    end
  end

  defp known_options(opts, _allowed),
    do: refused(:invalid_options, "expected a keyword list, got #{inspect(opts)}")

  defp sampling(nil), do: {:ok, nil}
  defp sampling(opts), do: Sampling.new(opts)

  defp estimator(value) when value in @estimators, do: {:ok, value}
  defp estimator(value), do: invalid_option(:estimator, value)

  defp precision_mode(value) when value in @precision_modes, do: {:ok, value}
  defp precision_mode(value), do: invalid_option(:precision_mode, value)

  defp order_by(:ordered, nil),
    do: refused(:order_by_required, "precision_mode :ordered needs :order_by (a total order)")

  defp order_by(:ordered, []),
    do: refused(:order_by_required, "precision_mode :ordered needs :order_by (a total order)")

  defp order_by(:ordered, terms) when is_list(terms) do
    Enum.reduce_while(terms, {:ok, []}, fn term, {:ok, acc} ->
      case order_term(term) do
        {:ok, sql} -> {:cont, {:ok, acc ++ [sql]}}
        error -> {:halt, error}
      end
    end)
  end

  defp order_by(:ordered, other), do: invalid_option(:order_by, other)
  defp order_by(_mode, nil), do: {:ok, []}

  defp order_by(_mode, _terms),
    do: refused(:conflicting_options, ":order_by is only used with precision_mode :ordered")

  defp order_term({column, direction}) when direction in [:asc, :desc] do
    with {:ok, sql} <- column_name(column),
         do: {:ok, sql <> " " <> String.upcase(Atom.to_string(direction))}
  end

  defp order_term({_column, direction}), do: invalid_option(:order_by, direction)
  defp order_term(column), do: column_name(column)

  defp statistics_list(class, mode, :error) do
    cond do
      class == :other -> {:ok, []}
      mode == :decimal -> {:ok, @decimal_statistics}
      true -> {:ok, @statistics}
    end
  end

  defp statistics_list(class, mode, {:ok, list}) when is_list(list) do
    allowed = if mode == :decimal, do: @decimal_statistics, else: @statistics

    cond do
      list == [] ->
        {:ok, []}

      class == :other ->
        refused(:unsupported_statistic, "statistics need a numeric column")

      bad = Enum.find(list, &(&1 not in @statistics)) ->
        invalid_option(:statistics, bad)

      bad = Enum.find(list, &(&1 not in allowed)) ->
        refused(
          :unsupported_statistic,
          "#{bad} is not exact in precision_mode :decimal; use :ordered"
        )

      true ->
        {:ok, Enum.uniq(list)}
    end
  end

  defp statistics_list(_class, _mode, {:ok, other}), do: invalid_option(:statistics, other)

  defp rounding_options(opts) do
    with {:ok, scale} <- bounded(opts, :decimal_scale, 10, 0..38),
         {:ok, digits} <- bounded(opts, :significant_digits, 34, 1..100) do
      case Keyword.get(opts, :rounding, :half_even) do
        rounding when rounding in @roundings ->
          {:ok, %{decimal_scale: scale, significant_digits: digits, rounding: rounding}}

        other ->
          invalid_option(:rounding, other)
      end
    end
  end

  defp bounded(opts, key, default, first..last//_) do
    case Keyword.get(opts, key, default) do
      value when is_integer(value) and value >= first and value <= last -> {:ok, value}
      other -> invalid_option(key, other)
    end
  end

  defp input_rounding(:float), do: :half_away_from_zero
  defp input_rounding(_class), do: :exact

  defp input_cast(_class, _type, mode, _rounding) when mode != :decimal, do: {:ok, nil}
  defp input_cast(:integer, _type, :decimal, _rounding), do: {:ok, "DECIMAL(38,0)"}
  defp input_cast(:float, _type, :decimal, r), do: {:ok, "DECIMAL(38,#{r.decimal_scale})"}

  defp input_cast(:decimal, type, :decimal, _rounding) do
    {:ok, {:decimal, _width, scale}} = SelectoDBDuckDB.TypeText.parse(type)
    {:ok, "DECIMAL(38,#{scale})"}
  end

  defp input_cast(:other, _type, :decimal, _rounding), do: {:ok, nil}

  defp statistics_map(map) when is_map(map) do
    case Enum.find(Map.keys(map), &(&1 not in @statistics)) do
      nil -> {:ok, map}
      bad -> invalid_option(:statistics, bad)
    end
  end

  defp statistics_map(other), do: invalid_option(:statistics, other)

  defp count(opts, key, required?) do
    case Keyword.fetch(opts, key) do
      {:ok, value} when is_integer(value) and value >= 0 -> {:ok, value}
      :error when not required? -> {:ok, nil}
      :error -> refused(:missing_option, "#{key} is required")
      {:ok, other} -> invalid_option(key, other)
    end
  end

  defp non_finite(opts) do
    case {Keyword.fetch(opts, :non_finite), Keyword.fetch(opts, :non_finite_count)} do
      {{:ok, %{nan: a, positive_infinity: b, negative_infinity: c} = map}, :error}
      when is_integer(a) and a >= 0 and is_integer(b) and b >= 0 and is_integer(c) and c >= 0 and
             map_size(map) == 3 ->
        {:ok, {map, a + b + c}}

      {{:ok, nil}, :error} ->
        {:ok, {nil, nil}}

      {:error, {:ok, total}} when is_integer(total) and total >= 0 ->
        {:ok, {nil, total}}

      {:error, :error} ->
        refused(:missing_option, "non_finite or non_finite_count is required")

      {{:ok, _}, {:ok, _}} ->
        refused(:conflicting_options, "give non_finite or non_finite_count, not both")

      {{:ok, other}, :error} ->
        invalid_option(:non_finite, other)

      {:error, {:ok, other}} ->
        invalid_option(:non_finite_count, other)
    end
  end

  defp optional_threads(nil), do: {:ok, nil}
  defp optional_threads(threads), do: positive_threads(threads)

  defp positive_threads(threads) when is_integer(threads) and threads > 0, do: {:ok, threads}
  defp positive_threads(other), do: invalid_option(:threads, other)

  defp set_threads(connection, threads),
    do: Adapter.execute(connection, "SET threads = " <> Integer.to_string(threads), [], [])

  ## Sources and names

  defp from_clause(source, sampling) do
    sample = if sampling, do: " " <> Sampling.tablesample(sampling), else: ""

    case source do
      {:query, sql, params} when (is_binary(sql) or is_list(sql)) and is_list(params) ->
        case SQLText.read_body(IO.iodata_to_binary(sql)) do
          {:read, body} ->
            {:ok, "(" <> body <> "\n) AS " <> Adapter.quote_identifier(@source_alias) <> sample,
             params}

          :other ->
            refused(:invalid_query, "the source must be one read query")
        end

      {schema, table} ->
        with {:ok, schema} <- column_name(schema), {:ok, table} <- column_name(table) do
          {:ok, schema <> "." <> table <> sample, []}
        end

      table ->
        with {:ok, table} <- column_name(table), do: {:ok, table <> sample, []}
    end
  end

  defp column_name(value) when is_binary(value) and value != "" do
    if String.contains?(value, <<0>>),
      do: refused(:invalid_name, "names may not contain NUL"),
      else: {:ok, Adapter.quote_identifier(value)}
  end

  defp column_name(value) when is_atom(value) and value not in [nil, true, false],
    do: column_name(Atom.to_string(value))

  defp column_name(value), do: refused(:invalid_name, "expected a name, got #{inspect(value)}")

  defp column_label(value) when is_atom(value), do: Atom.to_string(value)
  defp column_label(value), do: value

  defp invalid_option(key, value),
    do: refused(:invalid_option, "invalid #{key}: #{inspect(value)}")

  defp refused(reason, message, details \\ %{}) do
    {:error,
     Selecto.Error.validation_error(
       "DuckDB provenance refused: " <> message,
       Map.merge(%{adapter: :duckdb, reason: reason}, details)
     )}
  end
end
