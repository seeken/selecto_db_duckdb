defmodule SelectoDBDuckDB.Adapter do
  @moduledoc """
  DuckDB adapter for Selecto backed by `Duckdbex`.

  Writes reach this adapter through the governed entry point, `SelectoUpdato`.
  `execute_write/3` refuses a write without the `Selecto.Write.Authorization`
  issued for exactly that payload (`:ungoverned_write`).
  `execute_write_unsafe/3` skips that check and exists for trusted tooling and
  adapter tests only.
  """

  @behaviour Selecto.DB.Adapter
  @behaviour Selecto.DB.WriteAdapter

  alias Selecto.SQL.TypedParam
  alias Selecto.Write.{Batch, Command, Error, Graph, Preview, Result, ReferenceGuards}
  alias Selecto.Write.Graph.Materializer
  alias SelectoDBDuckDB.{DecimalRead, Driver, ReferenceCheck, TypeText, WriteCompiler}

  @missing_dependency {:adapter_dependency_missing, :duckdbex}
  # As the driver words what DuckDB refuses.
  @invalid_text "Invalid Input Error: a text parameter is not valid UTF-8"
  @transaction_depth_key {__MODULE__, :transaction_depth}

  @impl true
  def name, do: :duckdb

  @impl true
  def dialect, do: SelectoDBDuckDB.Dialect

  @impl true
  def capability(feature), do: %{feature: feature, supported?: supports?(feature)}

  @impl true
  def normalize_type(type) when is_binary(type) do
    case type |> String.trim() |> String.downcase() do
      value when value in ["tinyint", "smallint", "integer", "bigint", "hugeint"] -> :integer
      value when value in ["real", "float", "double"] -> :float
      value when value in ["decimal", "numeric"] -> :decimal
      value when value in ["varchar", "char", "text"] -> :string
      "boolean" -> :boolean
      "date" -> :date
      "time" -> :time
      "timestamp" -> :naive_datetime
      "timestamptz" -> :utc_datetime
      "json" -> :map
      "blob" -> :binary
      "uuid" -> :uuid
      _unknown -> type
    end
  end

  def normalize_type(type), do: Selecto.TypeSystem.normalize_type(type)

  @impl true
  def type_family(type), do: type |> normalize_type() |> Selecto.TypeFamily.of()

  @impl true
  def normalize_execution_result(%{rows: rows, columns: columns} = result) do
    {:ok, %{result | rows: rows || [], columns: Enum.map(columns || [], &to_string/1)}}
  end

  def normalize_execution_result(result), do: {:error, {:invalid_adapter_result, result}}

  @impl true
  def normalize_error(%Selecto.Error{} = error), do: Selecto.Error.normalize(error)

  # A statement that DuckDB itself does not implement is no failure of the query:
  # an API answers 501. Its message names no part of the domain, but stays here.
  def normalize_error("Not implemented Error:" <> _message) do
    Selecto.Error.validation_error("DuckDB does not support this statement", %{
      adapter: :duckdb,
      reason: :unsupported_feature,
      unsupported_feature: :statement
    })
  end

  # DuckDB messages quote key values, names and SQL text. Only a stable
  # category leaves the read path.
  def normalize_error(reason) when is_binary(reason) do
    Selecto.Error.query_error("DuckDB rejected the statement", nil, [], %{
      adapter: :duckdb,
      category: duckdb_error_category(reason)
    })
  end

  def normalize_error(reason), do: Selecto.Error.from_reason(reason)

  # Only how the message starts counts: later parts quote stored and sent values.
  defp duckdb_error_category("Constraint Error: " <> message) do
    case message do
      "Duplicate key " <> _ -> :unique_violation
      "PRIMARY KEY or UNIQUE constraint violation" <> _ -> :unique_violation
      "NOT NULL constraint failed" <> _ -> :not_null_violation
      "Violates foreign key constraint" <> _ -> :foreign_key_violation
      "CHECK constraint failed" <> _ -> :check_violation
      _other -> :database_error
    end
  end

  defp duckdb_error_category(_message), do: :database_error

  # Names of the schema only: "NOT NULL constraint failed: items.name". The other
  # messages quote values.
  defp constraint_column("Constraint Error: NOT NULL constraint failed: " <> column),
    do: column

  defp constraint_column(_message), do: nil

  @impl true
  def connect(connection) when is_reference(connection), do: {:ok, connection}
  def connect(opts) when is_map(opts), do: connect(Map.to_list(opts))

  def connect(opts) when is_list(opts) do
    if dependency_available?() do
      database = Keyword.get(opts, :database) || Keyword.get(opts, :path) || ":memory:"
      config = Keyword.get(opts, :config)

      with {:ok, db} <- open_database(database, config),
           {:ok, conn} <- Duckdbex.connection(db) do
        :ok = Duckdbex.release(db)
        {:ok, conn}
      end
    else
      {:error, @missing_dependency}
    end
  end

  def connect(other), do: {:error, {:invalid_connection_options, other}}

  @impl true
  def disconnect(connection) when is_reference(connection), do: Duckdbex.release(connection)
  def disconnect(_connection), do: :ok

  @impl true
  def execute(connection, query, params, _opts) do
    resolved_connection = resolve_connection(connection)

    cond do
      not dependency_available?() ->
        {:error, @missing_dependency}

      not is_reference(resolved_connection) ->
        {:error, {:invalid_connection, connection}}

      not text?(params) ->
        {:error, @invalid_text}

      true ->
        execute_query(resolved_connection, normalize_query(query), normalize_params(params || []))
    end
  end

  @impl true
  def execute_raw(connection, query, params) do
    execute(connection, query, params, [])
  end

  @doc """
  Streams a read query's rows lazily, one DuckDB result chunk at a time.

  Returns `{:ok, stream, columns}`. The query is bound (and refused, when
  DuckDB cannot bind it) before this returns; it runs each time the stream
  is enumerated. Every DECIMAL is returned as an exact `Decimal`, as from
  `execute/4`. Only queries stream; other statements are refused with a
  validation error.
  """
  @impl true
  def stream(connection, query, params, opts) do
    resolved_connection = resolve_connection(connection)

    cond do
      not dependency_available?() ->
        {:error, @missing_dependency}

      not is_reference(resolved_connection) ->
        {:error, {:invalid_connection, connection}}

      not text?(params) ->
        {:error, @invalid_text}

      true ->
        SelectoDBDuckDB.RowStream.open(
          resolved_connection,
          normalize_query(query),
          normalize_params(params || []),
          opts
        )
    end
  end

  @impl true
  def placeholder(index), do: ["$", Integer.to_string(index)]

  @impl true
  def parameter_placeholder(index, %Decimal{} = value) do
    if not is_integer(value.coef) do
      raise ArgumentError, "DuckDB decimal parameter must be finite"
    end

    # Decimal.normalize/1 applies the ambient precision context and can round
    # a valid 38-digit parameter before we even choose its SQL type.
    {digits, exponent} = exact_decimal_shape(value.coef, value.exp)

    scale = max(-exponent, 0)
    precision = max(digits + exponent, 0) + scale
    precision = max(precision, 1)

    if precision > 38 or scale > 38 do
      raise ArgumentError, "DuckDB decimal parameter exceeds supported precision"
    end

    # Duckdbex accepts exact decimal text for a DECIMAL parameter. Give the
    # parameter its own precision/scale before column comparison, including
    # coefficients beyond the driver's int64 tuple representation.
    # The scalar SELECT retains parameter metadata when DuckDB would otherwise
    # optimize away a lower-scale cast before Duckdbex binds the values.
    [
      "(SELECT CAST(",
      placeholder(index),
      " AS DECIMAL(",
      "38",
      ",",
      Integer.to_string(scale),
      ")))"
    ]
  end

  # The driver binds a datetime as text, which a parameter cast to TIMESTAMP refuses.
  # The scalar SELECT keeps the parameter's own type, as above.
  def parameter_placeholder(index, %TypedParam{value: %NaiveDateTime{}}),
    do: ["(SELECT CAST(", placeholder(index), " AS VARCHAR))"]

  def parameter_placeholder(index, value) do
    if text?(value),
      do: placeholder(index),
      else: raise(ArgumentError, "DuckDB text parameter must be valid UTF-8")
  end

  defp exact_decimal_shape(0, _exponent), do: {1, 0}

  defp exact_decimal_shape(coefficient, exponent) do
    digits = Integer.to_string(abs(coefficient))
    significant = String.trim_trailing(digits, "0")
    # One scan, rather than a big-integer division for each trailing zero.
    {byte_size(significant), exponent + byte_size(digits) - byte_size(significant)}
  end

  @impl true
  def quote_identifier(identifier) when is_binary(identifier) do
    escaped = String.replace(identifier, "\"", "\"\"")
    "\"#{escaped}\""
  end

  def quote_identifier(identifier), do: identifier |> to_string() |> quote_identifier()

  @impl true
  def rollup_sql(grouped_clauses), do: ["ROLLUP( ", grouped_clauses, " )"]

  @impl true
  def supports?(feature) do
    feature in [
      :cte,
      :native_null_ordering,
      :window_functions,
      :transactions,
      :rollup,
      :cube,
      :grouping_sets,
      :right_join,
      :full_join,
      :stream,
      :qualify,
      :asof_join,
      :sample,
      :tablesample,
      :repeatable_sample,
      :statistical_provenance,
      :approx_quantile,
      :histogram,
      :parquet,
      :csv,
      :exact_tenant_compare
    ]
  end

  # DuckDB folds identifier case, so a table matches case-insensitively, in
  # the named schema or the current one.
  @column_catalog_sql """
  SELECT column_name, data_type FROM information_schema.columns
  WHERE lower(table_name) = lower($1) AND lower(table_schema) = lower(COALESCE($2, current_schema()))
  ORDER BY ordinal_position
  """

  @column_collation_sql """
  SELECT sql FROM duckdb_tables()
  WHERE lower(table_name) = lower($1) AND lower(schema_name) = lower(COALESCE($2, current_schema()))
  """

  @impl Selecto.DB.WriteAdapter
  # information_schema data_type (DECIMAL(p,s), VARCHAR, INTEGER, ...) for
  # SelectoUpdato's verified candidate check (query_enforced_scalar v2).
  # DuckDB's catalog views do not report a column's collation: it appears
  # only in the table's regenerated CREATE statement. Every column is
  # therefore reported nondeterministic (identity: byte-identical decisions
  # only) when that statement declares any COLLATE, when it cannot be read,
  # or under a session default_collation; otherwise the columns use DuckDB's
  # binary comparison.
  def column_catalog(connection, table) when is_binary(table) do
    {schema, name} =
      case String.split(table, ".", parts: 2) do
        [schema, name] -> {schema, name}
        [name] -> {nil, name}
      end

    with {:ok, %{rows: rows}} <-
           execute(connection, @column_catalog_sql, [name, schema], []),
         {:ok, deterministic} <- deterministic_columns(connection, name, schema) do
      {:ok,
       Map.new(rows, fn [column, type] ->
         {column, %{type: String.downcase(type), deterministic: deterministic}}
       end)}
    end
  end

  defp deterministic_columns(connection, name, schema) do
    with {:ok, true} <- default_collation_deterministic(connection) do
      case execute(connection, @column_collation_sql, [name, schema], []) do
        {:ok, %{rows: [[sql]]}} when is_binary(sql) ->
          {:ok, not Regex.match?(~r/\bcollate\b/i, sql)}

        {:ok, _rows} ->
          {:ok, false}

        {:error, _reason} = error ->
          error
      end
    end
  end

  defp default_collation_deterministic(connection) do
    case execute(connection, "SELECT current_setting('default_collation')", [], []) do
      {:ok, %{rows: [[value]]}} when value in [nil, ""] -> {:ok, true}
      {:ok, %{rows: [[_value]]}} -> {:ok, false}
      {:error, _reason} = error -> error
      _other -> {:ok, false}
    end
  end

  @impl Selecto.DB.WriteAdapter
  def write_capabilities(connection) do
    version = server_version(connection)

    %{
      protocol_version: Selecto.Write.Capabilities.protocol_version(),
      insert: true,
      update: true,
      upsert: true,
      delete: true,
      returning: true,
      generated_keys: :returning,
      transactions: true,
      atomic_batch: true,
      write_graph: true,
      prepared_candidate_state: false,
      reference_conditions: SelectoDBDuckDB.ReferenceCheck.kinds(),
      stored_tenants: true,
      dialect: :duckdb,
      server_version: version,
      merge: false,
      merge_available: merge_version?(version),
      merge_parameter_binding: false
    }
  end

  @impl Selecto.DB.WriteAdapter
  def preview_write(connection, write, opts \\ [])

  def preview_write(connection, %Command{} = command, opts),
    do: WriteCompiler.preview(command, with_session_zone(opts, connection))

  def preview_write(connection, %Batch{} = batch, opts),
    do: WriteCompiler.preview(batch, with_session_zone(opts, connection))

  def preview_write(connection, %Graph{} = graph, opts),
    do: preview_graph(graph, with_session_zone(opts, connection))

  def preview_write(_connection, write, _opts), do: invalid_write_input(write)

  @doc """
  Executes a governed write.

  `opts[:authorization]` must be the `Selecto.Write.Authorization` that the
  governed entry point (`SelectoUpdato`) issued for exactly this command,
  batch, or graph. Without it the write fails with `:ungoverned_write` before
  any statement runs.
  """
  @impl Selecto.DB.WriteAdapter
  def execute_write(connection, write, opts \\ []) do
    with :ok <- Selecto.Write.Authorization.require_for(write, opts) do
      execute_write_unsafe(connection, write, opts)
    end
  end

  @doc """
  Executes a write without domain governance.

  For trusted tooling and adapter tests only; application code writes through
  `SelectoUpdato`.
  """
  @impl Selecto.DB.WriteAdapter
  def execute_write_unsafe(connection, write, opts \\ [])

  def execute_write_unsafe(connection, %Command{} = command, opts) do
    with :ok <- Command.validate(command) do
      with_write_transaction(connection, opts, fn tx, opts ->
        execute_write_command(tx, command, opts)
      end)
    end
  end

  def execute_write_unsafe(connection, %Batch{} = batch, opts) do
    with :ok <- Batch.validate(batch) do
      with_write_transaction(connection, opts, fn tx, opts ->
        Enum.reduce_while(batch.commands, {:ok, []}, fn command, {:ok, results} ->
          case execute_write_command(tx, command, opts) do
            {:ok, result} -> {:cont, {:ok, results ++ [result]}}
            {:error, _} = error -> {:halt, error}
          end
        end)
      end)
    end
  end

  def execute_write_unsafe(connection, %Graph{} = graph, opts) do
    with :ok <- Graph.validate(graph) do
      with_write_transaction(connection, opts, fn tx, opts ->
        execute_graph(tx, graph, opts)
      end)
    end
  end

  def execute_write_unsafe(_connection, write, _opts), do: invalid_write_input(write)

  defp preview_graph(%Graph{} = graph, opts) do
    graph.nodes
    |> Enum.reduce_while({:ok, [], %{}}, fn node, {:ok, statements, results} ->
      with {:ok, materialized} <- Materializer.materialize_node(node, results),
           {:ok, node_statements} <- preview_graph_node(materialized, opts) do
        next_results = Map.merge(results, Materializer.symbolic_results(materialized))
        {:cont, {:ok, statements ++ node_statements, next_results}}
      else
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, statements, _results} ->
        {:ok,
         %Preview{
           statements: statements,
           metadata: %{
             dialect: :duckdb,
             atomic?: true,
             graph?: true,
             strategy: :ordered_fallback,
             merge: false,
             merge_reason: :prepared_parameters_unsupported
           }
         }}

      error ->
        error
    end
  end

  defp preview_graph_node(node, opts) do
    row_results =
      node
      |> Materializer.symbolic_results()
      |> Map.new(fn {{_node_id, row_id}, result} -> {row_id, result} end)

    with {:ok, cleanup} <- Materializer.delete_missing_command(node, row_results) do
      commands = Enum.map(node.rows, & &1.command)
      commands = if cleanup, do: commands ++ [cleanup], else: commands

      Enum.reduce_while(commands, {:ok, []}, fn command, {:ok, statements} ->
        case WriteCompiler.compile(command, opts) do
          {:ok, statement} -> {:cont, {:ok, statements ++ [statement]}}
          {:error, _} = error -> {:halt, error}
        end
      end)
    end
  end

  defp execute_graph(connection, graph, opts) do
    graph.nodes
    |> Enum.reduce_while({:ok, %{}, 0, []}, fn node, {:ok, results, affected_rows, strategies} ->
      with {:ok, materialized} <- Materializer.materialize_node(node, results),
           {:ok, node_results, node_affected} <-
             execute_graph_node(connection, materialized, opts) do
        node_results =
          Map.new(node_results, fn {row_id, result} -> {{node.id, row_id}, result} end)

        {:cont,
         {:ok, Map.merge(results, node_results), affected_rows + node_affected,
          strategies ++ [{node.id, :ordered_fallback}]}}
      else
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, results, affected_rows, strategies} ->
        {:ok,
         %Result{
           operation: :graph,
           affected_rows: affected_rows,
           rows: Materializer.root_rows(graph, results),
           metadata:
             %{
               dialect: :duckdb,
               atomic?: true,
               node_strategies: Map.new(strategies)
             }
             |> Map.merge(Materializer.outcome_metadata(graph, results))
         }}

      error ->
        error
    end
  end

  defp execute_graph_node(connection, node, opts) do
    with {:ok, row_results, affected_rows} <- execute_graph_rows(connection, node.rows, opts),
         {:ok, cleanup} <-
           Materializer.delete_missing_command(node, row_results),
         {:ok, cleanup_affected} <- execute_graph_cleanup(connection, cleanup, opts) do
      {:ok, row_results, affected_rows + cleanup_affected}
    end
  end

  defp execute_graph_rows(connection, rows, opts) do
    Enum.reduce_while(rows, {:ok, %{}, 0}, fn row, {:ok, results, affected_rows} ->
      case execute_write_command(connection, row.command, opts) do
        {:ok, result} ->
          {:cont, {:ok, Map.put(results, row.id, result), affected_rows + result.affected_rows}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
  end

  defp execute_graph_cleanup(_connection, nil, _opts), do: {:ok, 0}

  defp execute_graph_cleanup(connection, command, opts) do
    case execute_write_command(connection, command, opts) do
      {:ok, result} -> {:ok, result.affected_rows}
      {:error, _} = error -> error
    end
  end

  defp execute_write_command(connection, command, opts) do
    case ReferenceGuards.generated_key(command) do
      nil -> execute_command(connection, command, opts)
      key -> execute_keyed_command(connection, command, key, opts)
    end
  end

  # A key that the database makes is held to its guards once the row is written.
  defp execute_keyed_command(connection, command, key, opts) do
    with {:ok, result} <-
           execute_command(connection, ReferenceGuards.returning_key(command, key), opts),
         :ok <-
           ReferenceGuards.check_keys(command, key, result.rows, &check_key(connection, &1, opts)) do
      {:ok, %{result | rows: ReferenceGuards.returned_rows(result.rows, command, key)}}
    end
  end

  defp check_key(connection, command, opts),
    do: answer(connection, WriteCompiler.compile_key_check(command, opts), opts)

  defp answer(connection, statement, opts) do
    with {:ok, statement} <- statement,
         {:ok, %{rows: [[answer]]}} <-
           execute(connection, statement.text, statement.params, opts) do
      {:ok, answer in [1, true]}
    else
      {:error, %Error{}} = error -> error
      {:error, reason} -> {:error, write_error(:execution_failed, reason)}
    end
  end

  defp execute_command(connection, command, opts) do
    with {:ok, statement} <- WriteCompiler.compile(command, opts),
         {:ok, query_result} <- execute_guarded_statement(connection, command, statement, opts),
         {:ok, affected_rows} <- enforce_cardinality(command, query_result),
         :ok <-
           ReferenceGuards.written(command, affected_rows, fn ->
             answer(connection, WriteCompiler.compile_match(command, opts), opts)
           end) do
      {:ok,
       %Result{
         operation: command.operation,
         affected_rows: affected_rows,
         rows: result_rows(command, query_result),
         metadata: %{dialect: :duckdb}
       }}
    else
      {:error, %Error{} = error} -> {:error, error}
      {:error, reason} -> {:error, write_error(:execution_failed, reason)}
    end
  end

  # A guarded INSERT/UPDATE/UPSERT (TW-09 post-image) returns its rows'
  # keys and is re-read by them after the statement (SelectoDBDuckDB.PostImage).
  defp execute_guarded_statement(connection, command, statement, opts) do
    case SelectoDBDuckDB.PostImage.prepare(command) do
      {:plain, _command} ->
        execute_checked(connection, command, command.returning, statement, opts)

      {:post_image, command} ->
        statement = %{
          statement
          | text: SelectoDBDuckDB.PostImage.returning(statement.text, command)
        }

        returned = SelectoDBDuckDB.PostImage.returned_columns(command)

        with {:ok, query_result} <-
               execute_checked(connection, command, returned, statement, opts),
             {query_result, keys} = SelectoDBDuckDB.PostImage.split_result(query_result, command),
             :ok <-
               SelectoDBDuckDB.PostImage.verify(
                 command,
                 keys,
                 &execute(connection, &1, &2, opts),
                 opts
               ) do
          {:ok, query_result}
        end
    end
  end

  # A written row must meet the conditions of its reference (SelectoDBDuckDB.ReferenceCheck).
  defp execute_checked(connection, command, returned, statement, opts) do
    execute = &execute(connection, &1, &2, opts)

    with {:ok, check} <- ReferenceCheck.prepare(command, execute, opts),
         {:ok, result, written} <- execute_returning(connection, returned, statement, check, opts),
         :ok <- ReferenceCheck.verify(check, command, written, execute),
         do: {:ok, result}
  end

  # Duckdbex truncates DECIMAL widths 10 to 18; a portable write's RETURNING
  # values are rebuilt from text returned beside them
  # (SelectoDBDuckDB.DecimalReturning).
  defp execute_returning(connection, returned, statement, check, opts) do
    {text, plan} = SelectoDBDuckDB.DecimalReturning.returning(statement.text, returned)
    text = ReferenceCheck.returning(text, returned != :none, check)

    case execute(connection, text, statement.params, opts) do
      {:ok, result} ->
        {result, written} = ReferenceCheck.split(result, check)

        with {:ok, result} <-
               SelectoDBDuckDB.DecimalReturning.finish_returning(result, plan),
             do: {:ok, result, written}

      {:error, reason} = error ->
        if TypeText.infinity_error?(reason),
          do: SelectoDBDuckDB.DecimalReturning.refusal(:infinite_time),
          else: error
    end
  end

  defp enforce_cardinality(%Command{expected_cardinality: expected}, result) do
    affected_rows = Map.get(result, :num_rows, length(Map.get(result, :rows, [])))

    if cardinality_matches?(affected_rows, expected) do
      {:ok, affected_rows}
    else
      {:error,
       Error.new(:cardinality_mismatch, "write affected an unexpected number of rows",
         details: %{expected: expected, actual: affected_rows}
       )}
    end
  end

  defp cardinality_matches?(count, {:exactly, expected}), do: count == expected
  defp cardinality_matches?(count, {:at_most, expected}), do: count <= expected
  defp cardinality_matches?(count, {:at_least, expected}), do: count >= expected
  defp cardinality_matches?(count, {:between, minimum, maximum}), do: count in minimum..maximum
  defp cardinality_matches?(_count, :many), do: true

  defp result_rows(%Command{returning: :none}, _result), do: []
  defp result_rows(_command, %{columns: ["Count"]}), do: []

  defp result_rows(_command, %{rows: rows, columns: columns}) do
    Enum.map(rows, fn row -> Map.new(Enum.zip(columns, row)) end)
  end

  defp invalid_write_input(write) do
    {:error,
     Error.new(:invalid_command, "expected a portable write command, batch, or graph",
       details: %{actual: write}
     )}
  end

  defp with_write_transaction(connection, opts, fun) do
    run = fn tx -> fun.(tx, with_session_zone(opts, tx)) end

    case transaction(connection, run, opts) do
      {:ok, result} -> {:ok, result}
      {:error, %Error{} = error} -> {:error, error}
      {:error, %Selecto.Error{type: :transaction_outcome_unknown}} -> unknown_outcome()
      {:error, reason} -> {:error, write_error(:transaction_failed, reason)}
    end
  end

  defp unknown_outcome, do: {:error, Error.transaction_outcome_unknown()}

  # The compiler asks only for a filter whose reading has no zone. A preview may
  # have no connection; its statement then casts in the session that runs it.
  defp with_session_zone(opts, connection) when connection in [nil, :compile_only], do: opts

  defp with_session_zone(opts, connection),
    do: Keyword.put(opts, :session_zone, fn -> session_zone(connection) end)

  defp session_zone(connection) do
    case execute(connection, "SELECT current_setting('TimeZone')", [], []) do
      {:ok, %{rows: [[zone]]}} -> {:ok, zone}
      {:ok, _unreadable} -> {:error, write_error(:execution_failed, :session_time_zone)}
      {:error, reason} -> {:error, write_error(:execution_failed, reason)}
    end
  end

  defp write_error(type, reason) when is_binary(reason) do
    case duckdb_error_category(reason) do
      :database_error ->
        Error.new(type, "DuckDB write failed",
          details: %{adapter: :duckdb, category: :database_error}
        )

      category ->
        Error.new(:native_constraint_violation, "DuckDB constraint rejected write",
          details: %{
            adapter: :duckdb,
            write_stage: type,
            category: category,
            column: constraint_column(reason),
            recoverable?: true
          }
        )
    end
  end

  defp write_error(type, reason),
    do: Error.adapter_failure(type, :duckdb, reason, "DuckDB write failed")

  defp server_version(connection) do
    case execute(connection, "SELECT version()", [], []) do
      {:ok, %{rows: [["v" <> version] | _]}} -> version
      {:ok, %{rows: [[version] | _]}} when is_binary(version) -> version
      _ -> nil
    end
  rescue
    _exception -> nil
  catch
    :exit, _reason -> nil
  end

  defp merge_version?(version) when is_binary(version) do
    case version |> String.split(".") |> Enum.take(2) |> Enum.map(&Integer.parse/1) do
      [{major, ""}, {minor, ""}] -> {major, minor} >= {1, 4}
      _ -> false
    end
  end

  defp merge_version?(_version), do: false

  @impl true
  def format_datetime(sel_iodata, "YYYY-MM-DD") do
    ["strftime(CAST(", sel_iodata, " AS TIMESTAMP), '%Y-%m-%d')"]
  end

  def format_datetime(sel_iodata, "YYYY-MM") do
    ["strftime(CAST(", sel_iodata, " AS TIMESTAMP), '%Y-%m')"]
  end

  def format_datetime(sel_iodata, "YYYY") do
    ["strftime(CAST(", sel_iodata, " AS TIMESTAMP), '%Y')"]
  end

  def format_datetime(sel_iodata, "YYYY-WW") do
    ["strftime(CAST(", sel_iodata, " AS TIMESTAMP), '%G-%V')"]
  end

  def format_datetime(sel_iodata, "YYYY-Q") do
    [
      "strftime(CAST(",
      sel_iodata,
      " AS TIMESTAMP), '%Y') || '-' || CAST(quarter(CAST(",
      sel_iodata,
      " AS TIMESTAMP)) AS VARCHAR)"
    ]
  end

  def format_datetime(sel_iodata, "MM") do
    ["strftime(CAST(", sel_iodata, " AS TIMESTAMP), '%m')"]
  end

  def format_datetime(sel_iodata, "DD") do
    ["strftime(CAST(", sel_iodata, " AS TIMESTAMP), '%d')"]
  end

  def format_datetime(sel_iodata, "D") do
    ["strftime(CAST(", sel_iodata, " AS TIMESTAMP), '%u')"]
  end

  def format_datetime(sel_iodata, "HH24") do
    ["strftime(CAST(", sel_iodata, " AS TIMESTAMP), '%H')"]
  end

  def format_datetime(sel_iodata, _format) do
    ["CAST(", sel_iodata, " AS VARCHAR)"]
  end

  @impl true
  def validate_connection(connection) do
    resolved_connection = resolve_connection(connection)

    cond do
      not dependency_available?() ->
        {:error, @missing_dependency}

      is_reference(resolved_connection) ->
        case execute(resolved_connection, "SELECT 1", [], []) do
          {:ok, _} -> :ok
          {:error, reason} -> {:error, {:connection_unhealthy, reason}}
        end

      true ->
        {:error, {:invalid_connection, connection}}
    end
  end

  @impl true
  def connection_info(connection) do
    resolved_connection = resolve_connection(connection)

    cond do
      is_reference(resolved_connection) ->
        case validate_connection(resolved_connection) do
          :ok ->
            %{type: :duckdb, connection: :duckdbex, status: :connected}

          {:error, reason} ->
            %{type: :duckdb, connection: :duckdbex, status: :disconnected, reason: reason}
        end

      true ->
        %{type: :duckdb, status: :invalid, value: connection}
    end
  end

  @impl true
  @spec rollback(term(), term()) :: no_return()
  def rollback(connection, reason) do
    throw({__MODULE__, :rollback, resolve_connection(connection), reason})
  end

  @impl true
  def transaction(connection, fun, opts \\ []) when is_function(fun, 1) do
    resolved_connection = resolve_connection(connection)
    depth = transaction_depth_for(resolved_connection)

    with :ok <- validate_connection(resolved_connection),
         :ok <- begin_transaction(resolved_connection, depth) do
      put_transaction_depth(resolved_connection, depth + 1)
      execute_transaction_fun(resolved_connection, fun, depth + 1, opts)
    else
      {:error, {:connection_unhealthy, %Selecto.Error{} = error}} -> {:error, error}
      error -> error
    end
  end

  defp begin_transaction(connection, 0) do
    case Duckdbex.begin_transaction(connection) do
      :ok -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp begin_transaction(connection, depth) do
    case execute(connection, "SAVEPOINT #{savepoint_name(depth + 1)}", [], []) do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp execute_transaction_fun(connection, fun, depth, opts) do
    case fun.(connection) do
      {:error, reason} ->
        rollback(connection, depth, reason)

      {:ok, result} ->
        case finalize_commit(connection, depth, opts) do
          :ok -> {:ok, result}
          {:error, reason} -> rollback(connection, depth, reason)
        end

      result ->
        case finalize_commit(connection, depth, opts) do
          :ok -> {:ok, result}
          {:error, reason} -> rollback(connection, depth, reason)
        end
    end
  rescue
    error ->
      rollback(connection, depth, error)
  catch
    :throw, {__MODULE__, :rollback, ^connection, reason} ->
      rollback(connection, depth, reason)

    kind, reason ->
      rollback(connection, depth, {kind, reason})
  after
    put_transaction_depth(connection, max(depth - 1, 0))
  end

  defp finalize_commit(connection, 1, opts) do
    case Duckdbex.commit(connection) do
      :ok -> :ok
      {:error, reason} -> {:error, commit_error(reason, opts)}
    end
  end

  defp finalize_commit(connection, depth, _opts) when depth > 1 do
    case execute(connection, "RELEASE SAVEPOINT #{savepoint_name(depth)}", [], []) do
      {:ok, _} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  # DuckDB refuses a COMMIT with an error of the transaction or a constraint, and rolls it
  # back. Any other error, such as a failed disk write, may have come after the write
  # reached the log. The transaction of a read (`selecto_read_transaction`) had nothing
  # to save.
  @doc false
  def commit_error(reason, opts) do
    refused? =
      is_binary(reason) and
        String.starts_with?(reason, ["TransactionContext Error", "Constraint Error"])

    if refused? or opts[:selecto_read_transaction] == true,
      do: reason,
      else: Selecto.Error.transaction_outcome_unknown()
  end

  defp rollback(connection, 1, reason) do
    _ = Duckdbex.rollback(connection)
    {:error, reason}
  end

  defp rollback(connection, depth, reason) when depth > 1 do
    savepoint = savepoint_name(depth)
    _ = execute(connection, "ROLLBACK TO SAVEPOINT #{savepoint}", [], [])
    _ = execute(connection, "RELEASE SAVEPOINT #{savepoint}", [], [])
    {:error, reason}
  end

  defp savepoint_name(depth), do: "selecto_sp_#{depth}"

  defp transaction_depth_for(connection) do
    transaction_depths = Process.get(@transaction_depth_key, %{})
    Map.get(transaction_depths, connection, 0)
  end

  defp put_transaction_depth(connection, depth) do
    transaction_depths = Process.get(@transaction_depth_key, %{})

    updated_depths =
      if depth <= 0 do
        Map.delete(transaction_depths, connection)
      else
        Map.put(transaction_depths, connection, depth)
      end

    Process.put(@transaction_depth_key, updated_depths)
    :ok
  end

  defp open_database(":memory:", nil), do: Duckdbex.open()
  defp open_database(database, nil), do: Duckdbex.open(database)

  defp open_database(database, %module{} = config) do
    if module == Duckdbex.Config do
      if database == ":memory:" do
        Duckdbex.open(config)
      else
        Duckdbex.open(database, config)
      end
    else
      {:error, {:invalid_duckdb_config, config}}
    end
  end

  defp open_database(_database, config), do: {:error, {:invalid_duckdb_config, config}}

  # Reads are planned so that every DECIMAL comes back exact, as a Decimal
  # (SelectoDBDuckDB.DecimalRead); other statements run unchanged.
  defp execute_query(connection, query, params) do
    run = &Driver.query(connection, &1, &2)

    with {:ok, plan} <- DecimalRead.plan(query, params, run) do
      case run.(plan.sql, params) do
        {:ok, result} -> DecimalRead.finish(result, plan)
        {:error, reason} when plan.kind == :read -> DecimalRead.error(reason)
        error -> error
      end
    end
  end

  defp resolve_connection(%{adapter: _adapter, connection: nested_connection}) do
    resolve_connection(nested_connection)
  end

  defp resolve_connection(%{conn: conn}) when is_reference(conn), do: conn
  defp resolve_connection(connection), do: connection

  defp normalize_query(query) when is_binary(query), do: query
  defp normalize_query(query), do: IO.iodata_to_binary(query)

  # The driver ends the VM for text that is not valid UTF-8.
  defp text?(value) when is_binary(value), do: String.valid?(value)
  defp text?([value | rest]), do: text?(value) and text?(rest)

  defp text?(value) when is_map(value) and not is_struct(value),
    do: Enum.all?(value, fn {key, item} -> text?(key) and text?(item) end)

  defp text?(_value), do: true

  defp normalize_params(params) when is_list(params), do: Enum.map(params, &normalize_param/1)
  defp normalize_params(params), do: params

  defp normalize_param(%Date{} = value), do: Date.to_iso8601(value)
  defp normalize_param(%Time{} = value), do: Time.to_iso8601(value)
  defp normalize_param(%NaiveDateTime{} = value), do: NaiveDateTime.to_iso8601(value)
  defp normalize_param(%DateTime{} = value), do: DateTime.to_iso8601(value)

  defp normalize_param(value) when is_map(value) do
    if Map.get(value, :__struct__) == Decimal and Code.ensure_loaded?(Decimal) do
      apply(Decimal, :to_string, [value, :normal])
    else
      value
    end
  end

  defp normalize_param(value), do: value

  defp dependency_available? do
    Code.ensure_loaded?(Duckdbex) and function_exported?(Duckdbex, :open, 0) and
      function_exported?(Duckdbex, :open, 1) and function_exported?(Duckdbex, :connection, 1) and
      function_exported?(Duckdbex, :query, 3) and function_exported?(Duckdbex, :columns, 1) and
      function_exported?(Duckdbex, :fetch_all, 1) and
      function_exported?(Duckdbex, :fetch_chunk, 1) and function_exported?(Duckdbex, :release, 1) and
      function_exported?(Duckdbex, :begin_transaction, 1) and
      function_exported?(Duckdbex, :commit, 1) and
      function_exported?(Duckdbex, :rollback, 1)
  end
end
