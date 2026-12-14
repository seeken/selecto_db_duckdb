defmodule SelectoDBDuckDB.Sampling do
  @moduledoc """
  Validated DuckDB sampling: `TABLESAMPLE` and `USING SAMPLE` with
  `REPEATABLE (seed)`.

  A sample is described by canonical options, as a keyword list or a map
  with atom or string keys:

    * `:method`: `:bernoulli`, `:system` or `:reservoir` (atoms, or the
      same names as strings in any case). Required.
    * `:percent`: a number from 0 to 100 (integer, float or `Decimal`).
    * `:rows`: a row count from 0 to 1,000,000,000, for `:reservoir` only
      (DuckDB refuses a row count for Bernoulli and system sampling).
    * `:seed`: an integer from 0 to 2,147,483,647 (DuckDB's limit),
      rendered as `REPEATABLE (seed)`.
    * `:repeatable`: `true` requires a `:seed`; `false` refuses one. When
      omitted, a sample is repeatable exactly when it has a seed.

  Give exactly one of `:percent` and `:rows`. Any other key, and any value
  that is not of the documented type and range (a string percent, a float
  or text seed, `NaN`, an unknown method), is refused. Every number in the
  SQL is rendered by this module, so no caller text reaches it.

      alias SelectoDBDuckDB.Sampling

      Sampling.tablesample(method: :bernoulli, percent: 10, seed: 42)
      #=> "TABLESAMPLE bernoulli(10 PERCENT) REPEATABLE (42)"

      Sampling.using_sample(%{"method" => "SYSTEM", "percent" => 5, "seed" => 7})
      #=> "USING SAMPLE system(5 PERCENT) REPEATABLE (7)"

      "SELECT avg(amount) FROM " <>
        Sampling.relation("sales", method: :reservoir, rows: 1_000, seed: 1, as: "s")

  ## TABLESAMPLE and USING SAMPLE

  DuckDB executes both forms natively, with the same methods, sizes and
  seeds. `TABLESAMPLE` follows a table reference (or a subquery with an
  alias) and samples that relation before joins and `WHERE`; `USING SAMPLE`
  follows the whole `FROM` clause and samples after joins, before `WHERE`.
  The size always carries its unit, because DuckDB reads a bare number as a
  row count.

  ## Repeatability

  Measured on DuckDB 1.4.4 (the engine Duckdbex 0.3.21 links) against
  `:memory:` databases with 3,000,000 rows:

    * a seeded `bernoulli` or `reservoir` sample drew the same rows on every
      run and at 1, 4 and 8 threads;
    * a seeded `system` sample drew different row groups from run to run
      whenever more than one thread scanned the table, and the same row
      groups on every run at `SET threads = 1`.

  DuckDB documents a seed as repeatable only for a single-threaded scan, so
  `determinism/2` reports a seeded sample as `:guaranteed` at one thread,
  `:observed` for `bernoulli` and `reservoir` at more threads, and
  `:not_guaranteed` for `system` at more threads.
  """

  alias SelectoDBDuckDB.Adapter

  @enforce_keys [:method, :seed, :repeatable]
  defstruct [:method, :percent, :rows, :seed, :repeatable]

  @type t :: %__MODULE__{
          method: :bernoulli | :system | :reservoir,
          percent: number() | Decimal.t() | nil,
          rows: non_neg_integer() | nil,
          seed: non_neg_integer() | nil,
          repeatable: boolean()
        }

  @methods [:bernoulli, :system, :reservoir]
  @method_names Map.new(@methods, &{Atom.to_string(&1), &1})
  @keys [:method, :percent, :rows, :seed, :repeatable]
  @key_names Map.new(@keys, &{Atom.to_string(&1), &1})

  @max_seed 2_147_483_647
  @max_rows 1_000_000_000
  @max_percent_text 64

  @doc "The largest seed DuckDB accepts in `REPEATABLE (seed)`."
  def max_seed, do: @max_seed

  @doc "The largest reservoir row count DuckDB accepts."
  def max_rows, do: @max_rows

  @doc """
  Validates sampling options into a `%SelectoDBDuckDB.Sampling{}`.

  Returns `{:ok, sampling}`, or `{:error, %Selecto.Error{type:
  :validation_error}}` whose `details.reason` names the refusal
  (`:invalid_method`, `:invalid_percent`, `:invalid_rows`, `:invalid_seed`,
  `:seed_required`, `:size_required`, `:conflicting_options`,
  `:unknown_option`, `:invalid_options`).
  """
  def new(%__MODULE__{} = sampling), do: {:ok, sampling}

  def new(opts) when is_list(opts) or is_map(opts) do
    with {:ok, opts} <- options(opts),
         {:ok, method} <- method(Map.get(opts, :method)),
         {:ok, size} <- size(method, opts),
         {:ok, seed} <- seed(Map.get(opts, :seed)),
         {:ok, repeatable} <- repeatable(Map.get(opts, :repeatable), seed) do
      {:ok,
       struct!(__MODULE__,
         method: method,
         percent: size[:percent],
         rows: size[:rows],
         seed: seed,
         repeatable: repeatable
       )}
    end
  end

  def new(other), do: refused(:invalid_options, "expected options, got #{inspect(other)}")

  @doc "As `new/1`, raising `ArgumentError` on invalid options."
  def new!(opts) do
    case new(opts) do
      {:ok, sampling} -> sampling
      {:error, %Selecto.Error{message: message}} -> raise ArgumentError, message
    end
  end

  @doc """
  `TABLESAMPLE method(size) [REPEATABLE (seed)]` for options or a
  validated sample. Raises `ArgumentError` on invalid options.
  """
  def tablesample(opts), do: "TABLESAMPLE " <> body(new!(opts))

  @doc """
  `USING SAMPLE method(size) [REPEATABLE (seed)]` for options or a
  validated sample. Raises `ArgumentError` on invalid options.
  """
  def using_sample(opts), do: "USING SAMPLE " <> body(new!(opts))

  @doc """
  A sampled table reference: `"schema"."table" [AS "alias"] TABLESAMPLE ...`.

  `table` is `"name"` or `{"schema", "name"}`; names are quoted by the
  adapter. The `:as` option (not a sampling option) names an alias.
  """
  def relation(table, opts) do
    {alias_name, opts} = pop_alias(opts)
    aliased = if alias_name, do: " AS " <> name(alias_name), else: ""
    relation_name(table) <> aliased <> " " <> tablesample(opts)
  end

  @doc """
  The sample as provenance metadata: `method`, `percent`, `rows`, `seed`,
  `repeatable` and the rendered `clause`.
  """
  def to_map(%__MODULE__{} = sampling) do
    %{
      method: sampling.method,
      percent: sampling.percent,
      rows: sampling.rows,
      seed: sampling.seed,
      repeatable: sampling.repeatable,
      clause: "TABLESAMPLE " <> body(sampling)
    }
  end

  @doc """
  How reproducible a sample is on a scan with `threads` threads:
  `:guaranteed`, `:observed` or `:not_guaranteed` (see the module docs).
  An unseeded sample is never reproducible; `nil` (no sample) is
  `:guaranteed`.
  """
  def determinism(nil, _threads), do: :guaranteed
  def determinism(%__MODULE__{seed: nil}, _threads), do: :not_guaranteed
  def determinism(%__MODULE__{}, 1), do: :guaranteed
  def determinism(%__MODULE__{method: :system}, _threads), do: :not_guaranteed
  def determinism(%__MODULE__{}, _threads), do: :observed

  ## Rendering

  defp body(%__MODULE__{} = sampling) do
    size =
      case sampling do
        %{rows: rows} when is_integer(rows) -> Integer.to_string(rows) <> " ROWS"
        %{percent: percent} -> number(percent) <> " PERCENT"
      end

    seed =
      case sampling.seed do
        nil -> ""
        seed -> " REPEATABLE (" <> Integer.to_string(seed) <> ")"
      end

    Atom.to_string(sampling.method) <> "(" <> size <> ")" <> seed
  end

  defp number(value) when is_integer(value), do: Integer.to_string(value)
  defp number(value) when is_float(value), do: :erlang.float_to_binary(value, [:short])
  defp number(%Decimal{} = value), do: Decimal.to_string(value, :normal)

  ## Validation

  defp options(opts) when is_list(opts) do
    if Keyword.keyword?(opts) do
      opts |> Map.new() |> options()
    else
      refused(:invalid_options, "expected a keyword list or a map")
    end
  end

  defp options(opts) when is_map(opts) do
    Enum.reduce_while(opts, {:ok, %{}}, fn {key, value}, {:ok, acc} ->
      case option_key(key) do
        {:ok, key} when is_map_key(acc, key) ->
          {:halt, refused(:conflicting_options, "#{key} is given more than once")}

        {:ok, key} ->
          {:cont, {:ok, Map.put(acc, key, value)}}

        :error ->
          {:halt, refused(:unknown_option, "unknown sampling option #{inspect(key)}")}
      end
    end)
  end

  defp option_key(key) when key in @keys, do: {:ok, key}
  defp option_key(key) when is_binary(key), do: Map.fetch(@key_names, key)
  defp option_key(_key), do: :error

  defp method(method) when method in @methods, do: {:ok, method}

  defp method(method) when is_binary(method) do
    case Map.fetch(@method_names, String.downcase(method)) do
      {:ok, method} -> {:ok, method}
      :error -> invalid_method(method)
    end
  end

  defp method(nil), do: refused(:invalid_method, "a sampling :method is required")
  defp method(method), do: invalid_method(method)

  defp invalid_method(method) do
    refused(
      :invalid_method,
      "sampling method must be :bernoulli, :system or :reservoir, got #{inspect(method)}"
    )
  end

  defp size(method, opts) do
    case {Map.get(opts, :percent), Map.get(opts, :rows)} do
      {nil, nil} ->
        refused(:size_required, "a sample needs :percent or :rows")

      {percent, nil} ->
        with {:ok, percent} <- percent(percent), do: {:ok, %{percent: percent}}

      {nil, rows} ->
        rows(method, rows)

      {_percent, _rows} ->
        refused(:conflicting_options, "give :percent or :rows, not both")
    end
  end

  defp percent(value) when is_integer(value) and value >= 0 and value <= 100, do: {:ok, value}
  defp percent(value) when is_float(value) and value >= 0 and value <= 100, do: {:ok, value}

  defp percent(%Decimal{} = value) do
    cond do
      Decimal.nan?(value) or Decimal.inf?(value) ->
        invalid_percent(value)

      Decimal.compare(value, 0) == :lt or Decimal.compare(value, 100) == :gt ->
        invalid_percent(value)

      byte_size(Decimal.to_string(value, :normal)) > @max_percent_text ->
        refused(:invalid_percent, "sample percent has too many digits")

      true ->
        {:ok, value}
    end
  end

  defp percent(value), do: invalid_percent(value)

  defp invalid_percent(value),
    do:
      refused(
        :invalid_percent,
        "sample percent must be a number from 0 to 100, got #{inspect(value)}"
      )

  defp rows(:reservoir, rows) when is_integer(rows) and rows >= 0 and rows <= @max_rows,
    do: {:ok, %{rows: rows}}

  defp rows(:reservoir, rows) do
    refused(
      :invalid_rows,
      "sample rows must be an integer from 0 to #{@max_rows}, got #{inspect(rows)}"
    )
  end

  defp rows(method, _rows) do
    refused(
      :invalid_rows,
      "#{method} sampling takes :percent; only :reservoir takes :rows"
    )
  end

  defp seed(nil), do: {:ok, nil}
  defp seed(seed) when is_integer(seed) and seed >= 0 and seed <= @max_seed, do: {:ok, seed}

  defp seed(seed) do
    refused(
      :invalid_seed,
      "sample seed must be an integer from 0 to #{@max_seed}, got #{inspect(seed)}"
    )
  end

  defp repeatable(nil, seed), do: {:ok, seed != nil}
  defp repeatable(true, nil), do: refused(:seed_required, "a repeatable sample needs a :seed")
  defp repeatable(true, _seed), do: {:ok, true}
  defp repeatable(false, nil), do: {:ok, false}

  defp repeatable(false, _seed),
    do: refused(:conflicting_options, "a seeded sample is repeatable; drop :seed or :repeatable")

  defp repeatable(other, _seed),
    do: refused(:invalid_options, "sample :repeatable must be a boolean, got #{inspect(other)}")

  ## Names

  defp pop_alias(%__MODULE__{} = sampling), do: {nil, sampling}
  defp pop_alias(opts) when is_list(opts), do: Keyword.pop(opts, :as)

  defp pop_alias(opts) when is_map(opts) do
    case {Map.pop(opts, :as), Map.has_key?(opts, "as")} do
      {{nil, opts}, true} -> Map.pop(opts, "as")
      {popped, _} -> popped
    end
  end

  defp pop_alias(other), do: {nil, other}

  defp relation_name({schema, table}), do: name(schema) <> "." <> name(table)
  defp relation_name(table), do: name(table)

  defp name(value) when is_binary(value) and value != "", do: Adapter.quote_identifier(value)
  defp name(value) when is_atom(value) and not is_nil(value), do: name(Atom.to_string(value))
  defp name(value), do: raise(ArgumentError, "expected a name, got #{inspect(value)}")

  defp refused(reason, message) do
    {:error,
     Selecto.Error.validation_error("DuckDB sample refused: " <> message, %{
       adapter: :duckdb,
       reason: reason
     })}
  end
end
