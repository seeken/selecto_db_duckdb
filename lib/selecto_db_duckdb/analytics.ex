defmodule SelectoDBDuckDB.Analytics do
  @moduledoc """
  DuckDB analytical SQL fragments: `QUALIFY`, `ASOF JOIN`,
  `USING SAMPLE ... REPEATABLE`, `approx_quantile` and `histogram`.

  Each function renders adapter-generated SQL from validated arguments.
  Names are quoted with `SelectoDBDuckDB.Adapter.quote_identifier/1`
  (`"col"` or `{"alias", "col"}` for a qualified column) and numbers are
  rendered by this module, so no caller text reaches the SQL. Invalid
  arguments raise `ArgumentError`.

      alias SelectoDBDuckDB.Analytics, as: A

      "SELECT region, amount FROM sales " <>
        A.qualify_top_n(partition_by: ["region"], order_by: [{"amount", :desc}], n: 1)

      "SELECT t.id, q.price FROM trades AS t " <>
        A.asof_join("quotes", "q", by: [{{"t", "symbol"}, {"q", "symbol"}}],
          match: {{"t", "ts"}, :>=, {"q", "ts"}})

      "SELECT count(*) FROM sales " <> A.sample(:bernoulli, {10, :percent}, seed: 42)

      "SELECT " <> A.approx_quantile("amount", [0.5, 0.9]) <> ", " <>
        A.histogram("region") <> " FROM sales"

  Reads run through `Adapter.execute/4` or `Adapter.stream/4`, so DECIMAL
  results (including `histogram` keys and `approx_quantile` values over
  DECIMAL columns) come back exact.
  """

  alias SelectoDBDuckDB.Adapter

  @doc """
  `QUALIFY row_number() OVER (PARTITION BY ... ORDER BY ...) <= n`: the
  first `n` rows of each partition.

  Options: `:order_by` (required; columns or `{column, :asc | :desc}`),
  `:partition_by` (columns, default none), `:n` (positive integer, default
  1) and `:function` (`:row_number`, the default, `:rank` or
  `:dense_rank`).
  """
  def qualify_top_n(opts) do
    order_by =
      Keyword.get(opts, :order_by) || raise ArgumentError, "qualify_top_n needs :order_by"

    n = Keyword.get(opts, :n, 1)
    function = Keyword.get(opts, :function, :row_number)

    unless is_integer(n) and n > 0, do: raise(ArgumentError, "qualify_top_n :n must be positive")

    unless function in [:row_number, :rank, :dense_rank],
      do:
        raise(ArgumentError, "qualify_top_n :function must be :row_number, :rank or :dense_rank")

    "QUALIFY " <>
      Atom.to_string(function) <>
      "() OVER (" <>
      window(Keyword.get(opts, :partition_by, []), order_by) <> ") <= " <> Integer.to_string(n)
  end

  @doc """
  `QUALIFY <window function> OVER (...) <op> <value>` for a ranking or
  counting window with a numeric bound.

  `function` is `:row_number`, `:rank`, `:dense_rank`, `:percent_rank`,
  `:cume_dist` or `:count`; `op` is one of `:<`, `:<=`, `:=`, `:>=`, `:>`;
  `value` is a number.
  """
  def qualify(function, op, value, opts \\ []) do
    unless function in [:row_number, :rank, :dense_rank, :percent_rank, :cume_dist, :count],
      do: raise(ArgumentError, "unsupported QUALIFY window function #{inspect(function)}")

    call = if function == :count, do: "count(*)", else: Atom.to_string(function) <> "()"

    "QUALIFY " <>
      call <>
      " OVER (" <>
      window(Keyword.get(opts, :partition_by, []), Keyword.get(opts, :order_by, [])) <>
      ") " <> comparison(op) <> " " <> number(value)
  end

  @doc """
  `ASOF JOIN table AS alias ON <equalities> AND <inequality>`.

  For each left row, joins the right row with the nearest `match` value.
  Options: `:match` (required) `{left, op, right}` with `op` one of `:>=`,
  `:>`, `:<=`, `:<`; `:by` (optional) `[{left, right}]` equalities; `:type`
  `:inner` (default) or `:left`. `table` may be `"name"` or
  `{"schema", "name"}`.
  """
  def asof_join(table, alias_name, opts) do
    {left, op, right} =
      case Keyword.get(opts, :match) do
        {left, op, right} when op in [:>=, :>, :<=, :<] -> {left, op, right}
        _ -> raise ArgumentError, "asof_join needs match: {left, :>= | :> | :<= | :<, right}"
      end

    kind =
      case Keyword.get(opts, :type, :inner) do
        :inner -> "ASOF JOIN "
        :left -> "ASOF LEFT JOIN "
        other -> raise ArgumentError, "unsupported ASOF join type #{inspect(other)}"
      end

    equalities =
      Enum.map(Keyword.get(opts, :by, []), fn
        {l, r} -> column(l) <> " = " <> column(r)
        other -> raise ArgumentError, "asof_join :by expects {left, right}, got #{inspect(other)}"
      end)

    conditions = equalities ++ [column(left) <> " " <> comparison(op) <> " " <> column(right)]

    kind <>
      relation(table) <> " AS " <> name(alias_name) <> " ON " <> Enum.join(conditions, " AND ")
  end

  @doc """
  `USING SAMPLE method(size) REPEATABLE (seed)`.

  `method` is `:bernoulli`, `:system` or `:reservoir`; `size` is
  `{number, :percent}` (0 to 100) or, for `:reservoir` only,
  `{count, :rows}`. With `seed:` (a non-negative integer) DuckDB draws the
  same sample on every run whose scan is repeatable (as on a single
  thread).
  """
  def sample(method, size, opts \\ [])

  def sample(method, size, opts) when method in [:bernoulli, :system, :reservoir] do
    size =
      case size do
        {value, :percent} when is_number(value) and value >= 0 and value <= 100 ->
          number(value) <> " PERCENT"

        {count, :rows} when is_integer(count) and count >= 0 and method == :reservoir ->
          Integer.to_string(count) <> " ROWS"

        other ->
          raise ArgumentError,
                "sample size must be {0..100, :percent}, or {n, :rows} for :reservoir, " <>
                  "got #{inspect(other)}"
      end

    seed =
      case Keyword.get(opts, :seed) do
        nil ->
          ""

        seed when is_integer(seed) and seed >= 0 ->
          " REPEATABLE (" <> Integer.to_string(seed) <> ")"

        other ->
          raise ArgumentError, "sample seed must be a non-negative integer, got #{inspect(other)}"
      end

    "USING SAMPLE " <> Atom.to_string(method) <> "(" <> size <> ")" <> seed
  end

  def sample(method, _size, _opts),
    do: raise(ArgumentError, "unsupported sample method #{inspect(method)}")

  @doc """
  `approx_quantile(column, q)` for a quantile in 0..1, or a list of them
  (one list value per quantile). DuckDB returns an approximate BIGINT for a
  scalar quantile of a DECIMAL column and keeps the DECIMAL type for the
  list form.
  """
  def approx_quantile(column, quantiles) when is_list(quantiles) and quantiles != [] do
    "approx_quantile(" <>
      column(column) <> ", [" <> Enum.map_join(quantiles, ", ", &quantile/1) <> "])"
  end

  def approx_quantile(column, quantile),
    do: "approx_quantile(" <> column(column) <> ", " <> quantile(quantile) <> ")"

  @doc "`histogram(column)`: a MAP from each distinct value to its count."
  def histogram(column), do: "histogram(" <> column(column) <> ")"

  @doc "`alias AS name` for any fragment rendered by this module."
  def as(fragment, alias_name) when is_binary(fragment),
    do: fragment <> " AS " <> name(alias_name)

  defp window(partition_by, order_by) do
    partition =
      case List.wrap(partition_by) do
        [] -> []
        columns -> ["PARTITION BY " <> Enum.map_join(columns, ", ", &column/1)]
      end

    order =
      case List.wrap(order_by) do
        [] -> []
        terms -> ["ORDER BY " <> Enum.map_join(terms, ", ", &order_term/1)]
      end

    Enum.join(partition ++ order, " ")
  end

  defp order_term({column, :asc}), do: column(column) <> " ASC"
  defp order_term({column, :desc}), do: column(column) <> " DESC"

  defp order_term({_column, direction}),
    do: raise(ArgumentError, "invalid direction #{inspect(direction)}")

  defp order_term(column), do: column(column)

  defp comparison(op) when op in [:<, :<=, :=, :>=, :>], do: Atom.to_string(op)
  defp comparison(op), do: raise(ArgumentError, "invalid comparison #{inspect(op)}")

  defp quantile(value) when is_number(value) and value >= 0 and value <= 1, do: number(value)

  defp quantile(%Decimal{} = value) do
    if Decimal.compare(value, 0) != :lt and Decimal.compare(value, 1) != :gt,
      do: Decimal.to_string(value, :normal),
      else: raise(ArgumentError, "quantile must be in 0..1")
  end

  defp quantile(value),
    do: raise(ArgumentError, "quantile must be in 0..1, got #{inspect(value)}")

  defp number(value) when is_integer(value), do: Integer.to_string(value)
  defp number(value) when is_float(value), do: :erlang.float_to_binary(value, [:short])
  defp number(value), do: raise(ArgumentError, "expected a number, got #{inspect(value)}")

  defp column({qualifier, column}), do: name(qualifier) <> "." <> name(column)
  defp column(column), do: name(column)

  defp relation({schema, table}), do: name(schema) <> "." <> name(table)
  defp relation(table), do: name(table)

  defp name(value) when is_binary(value) and value != "", do: Adapter.quote_identifier(value)
  defp name(value) when is_atom(value) and not is_nil(value), do: name(Atom.to_string(value))
  defp name(value), do: raise(ArgumentError, "expected a name, got #{inspect(value)}")
end
