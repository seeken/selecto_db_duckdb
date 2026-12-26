defmodule SelectoDBDuckDB.ReferenceCheck do
  @moduledoc false

  # The checks of `metadata.reference_conditions` (Selecto.Write.ReferenceConditions).
  # DuckDB takes no subquery in RETURNING or in DO UPDATE, so the statement returns the
  # primary key and the columns that the checks read, as text, and a second one in the same
  # transaction looks for the stored row with these values that meets them. The bytes of the
  # text are compared: a collation may take the row of tenant ACME for that of acme.
  #
  # Whether an upsert inserts or updates is read before it. The transaction sees one
  # state of the database, and a row that another one adds in between fails the upsert.

  alias Selecto.Write.{Command, Error, ReferenceConditions, ReferenceGuards}
  alias SelectoDBDuckDB.WriteCompiler

  @alias "selecto_reference_"

  @kinds [
    insert: :stored,
    insert: :parent,
    insert: :child,
    insert: :tenant,
    insert: :hidden,
    update: :stored,
    update: :parent,
    update: :child,
    update: :tenant,
    update: :hidden,
    upsert: :stored,
    upsert: :parent,
    upsert: :child,
    upsert: :tenant,
    upsert: :hidden,
    upsert: :conflict
  ]

  @doc "The checks that this module makes. The core refuses a write that needs another one."
  def kinds, do: @kinds

  @type t :: %{commands: [Command.t()], columns: [String.t()]} | nil

  @spec prepare(Command.t(), (String.t(), [term()] -> {:ok, map()} | {:error, term()}), keyword()) ::
          {:ok, t()} | {:error, term()}
  def prepare(%Command{metadata: %{reference_conditions: _}} = command, execute, opts) do
    with {:ok, commands} <- commands(command, execute, opts) do
      case commands |> Enum.flat_map(&ReferenceConditions.columns/1) |> Enum.uniq() do
        [] ->
          {:ok, nil}

        columns ->
          {:ok, %{commands: commands, columns: Enum.uniq(written_key(command) ++ columns)}}
      end
    end
  end

  def prepare(_command, _execute, _opts), do: {:ok, nil}

  defp written_key(command), do: Map.get(command.metadata, :written_key, [])

  defp commands(%Command{operation: :upsert} = command, execute, opts) do
    update = ReferenceConditions.update_part(command)

    if ReferenceConditions.columns(update) == [] do
      {:ok, [command]}
    else
      with {:ok, probe} <- WriteCompiler.compile_conflict_probe(command, opts),
           {:ok, %{rows: [[found]]}} <- execute.(probe.text, probe.params),
           do: {:ok, if(found, do: [command, update], else: [command])}
    end
  end

  defp commands(command, _execute, _opts), do: {:ok, [command]}

  @spec returning(String.t(), boolean(), t()) :: String.t()
  def returning(text, _returning?, nil), do: text

  def returning(text, returning?, %{columns: columns}) do
    columns =
      columns
      |> Enum.with_index(1)
      |> Enum.map_join(", ", fn {column, index} ->
        "CAST(#{quote_id(column)} AS VARCHAR) AS #{@alias}#{index}"
      end)

    text <> if(returning?, do: ", ", else: " RETURNING ") <> columns
  end

  @doc "Takes the columns of `returning/3` out of the result."
  @spec split(map(), t()) :: {map(), [[String.t() | nil]]}
  def split(result, nil), do: {result, []}

  def split(%{columns: columns, rows: rows} = result, %{columns: added}) do
    width = length(columns) - length(added)
    {rows, written} = rows |> Enum.map(&Enum.split(&1, width)) |> Enum.unzip()
    rows = if width == 0, do: [], else: rows

    {result
     |> Map.merge(%{columns: Enum.take(columns, width), rows: rows})
     |> Map.put(:num_rows, length(written)), Enum.uniq(written)}
  end

  @spec verify(t(), Command.t(), [[String.t() | nil]], (String.t(), [term()] ->
                                                          {:ok, map()} | {:error, term()})) ::
          :ok | {:error, Error.t() | term()}
  def verify(_check, _command, [], _execute), do: :ok

  def verify(%{commands: commands, columns: columns}, command, written, execute) do
    # DuckDB binds at most 65535 values.
    written
    |> Enum.chunk_every(1000)
    |> Enum.reduce_while(:ok, fn rows, :ok ->
      case count_failed(commands, columns, command, rows, execute) do
        {:ok, %{rows: [[0]]}} -> {:cont, :ok}
        {:ok, _failed} -> {:halt, ReferenceGuards.refused()}
        error -> {:halt, error}
      end
    end)
  end

  defp count_failed(commands, columns, command, rows, execute) do
    width = length(columns)
    params = List.flatten(rows)

    values =
      Enum.map_join(0..(length(rows) - 1), ", ", fn row ->
        "(" <>
          Enum.map_join(1..width, ", ", &"CAST($#{row * width + &1} AS VARCHAR)") <> ")"
      end)

    table = command.relation |> to_string() |> String.split(".") |> List.last() |> quote_id()

    same =
      columns
      |> Enum.with_index(1)
      |> Enum.map(fn {column, index} ->
        "encode(CAST(#{table}.#{quote_id(column)} AS VARCHAR)) IS NOT DISTINCT FROM " <>
          "encode(#{@alias}written.#{@alias}#{index})"
      end)

    {checks, params} =
      Enum.flat_map_reduce(commands, params, fn command, params ->
        case ReferenceConditions.row(
               command,
               SelectoDBDuckDB.Adapter,
               &WriteCompiler.guard_tenant/3,
               offset: length(params)
             ) do
          nil -> {[], params}
          {text, added} -> {[text], params ++ added}
        end
      end)

    names = Enum.map_join(1..width, ", ", &"#{@alias}#{&1}")

    execute.(
      "SELECT count(*) FROM (VALUES #{values}) AS #{@alias}written(#{names}) WHERE NOT EXISTS (" <>
        "SELECT 1 FROM #{WriteCompiler.quote_relation(command.relation)} WHERE " <>
        Enum.join(same ++ checks, " AND ") <> ")",
      params
    )
  end

  defp quote_id(name), do: SelectoDBDuckDB.Adapter.quote_identifier(name)
end
