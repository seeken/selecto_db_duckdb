defmodule SelectoDBDuckDB.WriteCompiler do
  @moduledoc false

  alias Selecto.Builder.ExactCompare
  alias Selecto.SQL.TypedParam

  alias Selecto.Write.{
    AssociationRows,
    Batch,
    Command,
    Error,
    Preview,
    ReferenceConditions,
    ReferenceGuards
  }

  alias SelectoDBDuckDB.WriteValue

  @spec preview(Command.t() | Batch.t(), keyword()) ::
          {:ok, Preview.t()} | {:error, Error.t()}
  def preview(%Batch{commands: commands}, opts) do
    with {:ok, statements} <- map_commands(commands, &compile(&1, opts)) do
      {:ok, %Preview{statements: statements, metadata: %{dialect: :duckdb, atomic?: true}}}
    end
  end

  def preview(%Command{} = command, opts) do
    with {:ok, statement} <- compile(command, opts) do
      {:ok, %Preview{statements: [statement], metadata: %{dialect: :duckdb}}}
    end
  end

  @spec compile(Command.t(), keyword()) ::
          {:ok, %{text: String.t(), params: [term()]}} | {:error, Error.t()}
  def compile(%Command{operation: :insert} = command, opts), do: compile_insert(command, opts)
  def compile(%Command{operation: :upsert} = command, opts), do: compile_upsert(command, opts)
  def compile(%Command{operation: :update} = command, opts), do: compile_update(command, opts)
  def compile(%Command{operation: :delete} = command, opts), do: compile_delete(command, opts)

  @doc false
  # The statement that holds a generated key to its guards (ReferenceGuards.for_key/3).
  def compile_key_check(%Command{} = command, opts) do
    opts = with_field_types(opts, command.metadata)

    with {:ok, assignments} <- compile_assignments(command.assignments, opts),
         {:ok, guards} <- compile_foreign_key_guards(command.metadata, assignments, 0) do
      {:ok,
       %{
         text: "SELECT CASE WHEN #{guards.text} THEN 1 ELSE 0 END",
         params: guards.params
       }}
    end
  end

  @doc false
  # Whether an update finds a row, for one whose guards let it write none.
  def compile_match(%Command{} = command, opts) do
    opts = with_field_types(opts, command.metadata)

    with {:ok, predicate} <- compile_predicate(command.predicate, opts, 0) do
      {:ok,
       %{
         text:
           "SELECT EXISTS (SELECT 1 FROM #{quote_relation(command.relation)} WHERE #{predicate.text})",
         params: predicate.params
       }}
    end
  end

  @doc false
  # Whether an upsert finds a stored row by its conflict target. A field of it that the
  # command does not assign leaves this open: it counts as found.
  def compile_conflict_probe(%Command{metadata: metadata} = command, opts) do
    opts = with_field_types(opts, metadata)
    target = metadata |> Map.get(:conflict_target, []) |> Enum.map(&to_string/1)
    assignments = Enum.filter(command.assignments, &(to_string(&1.field) in target))

    with {:ok, assignments} <- compile_assignments(assignments, opts) do
      if length(assignments) == length(target) do
        {columns, values, params} = assignment_parts(assignments)
        match = columns |> Enum.zip_with(values, &"#{&1} = #{&2}") |> Enum.join(" AND ")

        {:ok,
         %{
           text:
             "SELECT EXISTS (SELECT 1 FROM #{quote_relation(command.relation)} WHERE #{match})",
           params: params
         }}
      else
        {:ok, %{text: "SELECT true", params: []}}
      end
    end
  end

  @doc false
  # The tenant column of a referenced row, held to the tenants of a guard.
  def guard_tenant(guard, column, offset) do
    {:ok, text, params} = tenant_equalities(column, guard, offset)
    {text, params}
  end

  defp compile_insert(command, opts) do
    opts = with_field_types(opts, command.metadata)

    with {:ok, assignments} <- compile_assignments(command.assignments, opts),
         :ok <- require_assignments(assignments, :insert),
         {:ok, returning} <- compile_returning(command.returning),
         {:ok, guards} <- compile_foreign_key_guards(command.metadata, assignments) do
      {columns, values, params} = assignment_parts(assignments)

      values_clause =
        if guards.text,
          do: "SELECT #{Enum.join(values, ", ")} WHERE #{guards.text}",
          else: "VALUES (#{Enum.join(values, ", ")})"

      {:ok,
       %{
         text:
           "INSERT INTO #{quote_relation(command.relation)} (#{Enum.join(columns, ", ")}) " <>
             values_clause <> returning,
         params: params ++ guards.params
       }}
    end
  end

  defp compile_upsert(command, opts) do
    opts = with_field_types(opts, command.metadata)

    with {:ok, assignments} <- compile_assignments(command.assignments, opts),
         :ok <- require_assignments(assignments, :upsert),
         {:ok, conflict_target} <- compile_conflict_target(command.metadata),
         {:ok, update_assignments} <-
           compile_upsert_update_fields(command.metadata, assignments),
         {:ok, returning} <- compile_returning(command.returning),
         {:ok, guards} <- compile_foreign_key_guards(command.metadata, assignments) do
      {columns, values, params} = assignment_parts(assignments)

      values_clause =
        if guards.text,
          do: "SELECT #{Enum.join(values, ", ")} WHERE #{guards.text}",
          else: "VALUES (#{Enum.join(values, ", ")})"

      {:ok,
       %{
         text:
           "INSERT INTO #{quote_relation(command.relation)} (#{Enum.join(columns, ", ")}) " <>
             values_clause <>
             " ON CONFLICT (#{conflict_target}) #{compile_conflict_action(update_assignments)}" <>
             if(update_assignments == [], do: "", else: conflict_condition(command, opts)) <>
             returning,
         params: params ++ guards.params
       }}
    end
  end

  # A unique index finds "a" for "A" under COLLATE NOCASE. That row is another tenant's:
  # it is updated only if its tenant is exactly the new one.
  defp conflict_condition(command, opts) do
    table = command.relation |> to_string() |> String.split(".") |> List.last()

    exact =
      for field <- List.wrap(command.metadata[:conflict_target]), exact_field?(field, opts) do
        same_tenant("#{quote_identifier(table)}", field, true)
      end

    # The row that an upsert finds keeps its tenant.
    exact =
      exact ++
        for field <- Map.get(command.metadata, :stored_tenants, []) do
          if ReferenceConditions.no_tenant?(command, field),
            do: "#{quote_identifier(table)}.#{quote_identifier(field)} IS NULL",
            else: same_tenant("#{quote_identifier(table)}", field, exact_field?(field, opts))
        end

    if exact == [], do: "", else: " WHERE " <> Enum.join(exact, " AND ")
  end

  defp same_tenant(table, field, exact?) do
    column = quote_identifier(field)

    equal = "#{table}.#{column} = EXCLUDED.#{column}"

    # same_bytes/3 is true for a type without a collation, such as UUID: it stands beside `=`.
    if exact? do
      bytes = ExactCompare.same_bytes("#{table}.#{column}", "EXCLUDED.#{column}", :duckdb)
      IO.iodata_to_binary(["(", equal, " AND ", bytes, ")"])
    else
      equal
    end
  end

  defp compile_update(%Command{predicate: nil}, _opts),
    do: {:error, Error.new(:missing_predicate, "update requires a portable predicate")}

  defp compile_update(command, opts) do
    opts = with_field_types(opts, command.metadata)

    with {:ok, assignments} <- compile_assignments(command.assignments, opts),
         :ok <- require_assignments(assignments, :update),
         {:ok, predicate} <-
           compile_predicate(command.predicate, opts, assignment_parameter_count(assignments)),
         {:ok, guards} <-
           compile_foreign_key_guards(
             command.metadata,
             assignments,
             assignment_parameter_count(assignments) + length(predicate.params)
           ),
         {:ok, returning} <- compile_returning(command.returning) do
      {columns, values, assignment_params} = assignment_parts(assignments)
      set = Enum.zip_with(columns, values, &"#{&1} = #{&2}") |> Enum.join(", ")

      guard_text =
        case guards.text do
          nil -> ""
          text -> " AND " <> text
        end

      {:ok,
       %{
         text:
           "UPDATE #{quote_relation(command.relation)} SET #{set} WHERE #{predicate.text}" <>
             guard_text <> returning,
         params: assignment_params ++ predicate.params ++ guards.params
       }}
    end
  end

  defp compile_delete(%Command{predicate: nil}, _opts),
    do: {:error, Error.new(:missing_predicate, "delete requires a portable predicate")}

  defp compile_delete(command, opts) do
    opts = with_field_types(opts, command.metadata)

    with {:ok, predicate} <- compile_predicate(command.predicate, opts, 0),
         {:ok, returning} <- compile_returning(command.returning) do
      {:ok,
       %{
         text:
           "DELETE FROM #{quote_relation(command.relation)} WHERE #{predicate.text}" <> returning,
         params: predicate.params
       }}
    end
  end

  @doc false
  # The caller's own conditions (`metadata.caller_predicates`) keep the column's
  # collation, as in a read, beside the host's on the same column.
  def compile_predicate(predicate, opts \\ [], offset \\ 0) do
    opts =
      if predicate in Keyword.get(opts, :caller_predicates, []),
        do: Keyword.put(opts, :exact_fields, []),
        else: opts

    compile_condition(predicate, opts, offset)
  end

  @doc false
  # The options for the predicate of a command. Tenant and site columns compare by their
  # bytes in it (Selecto.Builder.ExactCompare).
  def predicate_opts(%{metadata: metadata}, opts) do
    opts
    |> Keyword.put(:exact_fields, ExactCompare.write_fields(metadata))
    |> Keyword.put(:caller_predicates, Map.get(metadata, :caller_predicates, []))
  end

  # The rows of an equality or a list that also have the bytes of one of the values. The
  # values are bound again: DuckDB cannot use one parameter both as an ENUM and as text.
  defp with_same_bytes(compiled, column, values, opts, next) do
    values
    |> Enum.reduce_while({:ok, [], [], next}, fn value, {:ok, texts, params, next} ->
      case compile_value(value, opts, next) do
        {:ok, value} ->
          same = same_bytes(column, value.text)

          {:cont, {:ok, [same | texts], params ++ value.params, next + length(value.params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, texts, params, _next} ->
        {:ok,
         %{
           text: "(#{compiled.text} AND #{texts |> Enum.reverse() |> any_of()})",
           params: compiled.params ++ params
         }}

      error ->
        error
    end
  end

  # The CASE gives the value the type of the column, as beside it in the equality. Cast to
  # text alone, it would have to be bound as text, which the driver refuses for a number.
  defp same_bytes(column, value) do
    column
    |> ExactCompare.same_bytes("CASE WHEN FALSE THEN #{column} ELSE #{value} END", :duckdb)
    |> IO.iodata_to_binary()
  end

  defp exact_field?(field, opts), do: to_string(field) in Keyword.get(opts, :exact_fields, [])

  # Whether an equality or a list compares the bytes of the column, != with `negated?`: only
  # where a match admits a row. A limit of the host may only get narrower.
  defp exact_condition?(field, opts, negated? \\ false),
    do: Keyword.get(opts, :negated, false) == negated? and exact_field?(field, opts)

  defp exact_value_field?({:field, field}, opts, negated?),
    do: exact_condition?(field, opts, negated?)

  defp exact_value_field?(_value, _opts, _negated?), do: false

  defp compile_condition({:and, predicates}, opts, offset) when is_list(predicates),
    do: compile_predicate_list(predicates, " AND ", opts, offset)

  defp compile_condition({:or, predicates}, opts, offset) when is_list(predicates),
    do: compile_predicate_list(predicates, " OR ", opts, offset)

  defp compile_condition({:not, predicate}, opts, offset) do
    # Under a negation the exact form of = and IN would admit rows, not refuse them.
    opts = Keyword.update(opts, :negated, true, &not/1)

    with {:ok, compiled} <- compile_predicate(predicate, opts, offset) do
      {:ok, %{text: "NOT (#{compiled.text})", params: compiled.params}}
    end
  end

  defp compile_condition({:in, {:field, field}, values}, opts, offset)
       when is_list(values) and values != [] do
    opts = with_known_zone(opts, values)

    values
    |> Enum.reduce_while({:ok, [], [], offset}, fn value, {:ok, texts, params, next} ->
      case compile_value(value, opts, next) do
        {:ok, compiled} ->
          {:cont,
           {:ok, [compiled.text | texts], params ++ compiled.params,
            next + length(compiled.params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, texts, params, next} ->
        column = quote_field(field, opts)

        compiled = %{
          text: "#{column} IN (#{texts |> Enum.reverse() |> Enum.join(", ")})",
          params: params
        }

        if exact_condition?(field, opts),
          do: with_same_bytes(compiled, column, values, opts, next),
          else: {:ok, compiled}

      error ->
        error
    end
  end

  defp compile_condition({operator, {:field, field}, value}, opts, offset)
       when operator in [:eq, :neq, :gt, :gte, :lt, :lte] do
    column = quote_field(field, opts)

    exact? =
      operator in [:eq, :neq] and
        (exact_condition?(field, opts, operator == :neq) or
           exact_value_field?(value, opts, operator == :neq))

    with {:ok, compiled} <- compile_value(value, opts, offset) do
      if exact? do
        equal = %{compiled | text: "#{column} = #{compiled.text}"}
        next = offset + length(compiled.params)

        with {:ok, exact} <- with_same_bytes(equal, column, [value], opts, next),
             do:
               {:ok, if(operator == :eq, do: exact, else: %{exact | text: "NOT " <> exact.text})}
      else
        operator_text = %{eq: "=", neq: "!=", gt: ">", gte: ">=", lt: "<", lte: "<="}[operator]
        {:ok, %{compiled | text: "#{column} #{operator_text} #{compiled.text}"}}
      end
    end
  end

  defp compile_condition({:associated, association}, opts, offset) do
    AssociationRows.condition(
      association,
      SelectoDBDuckDB.Adapter,
      opts[:predicate_relation_alias],
      offset,
      &compile_predicate(&1, opts, &2)
    )
  end

  defp compile_condition({:is_null, {:field, field}}, opts, _offset),
    do: {:ok, %{text: "#{quote_field(field, opts)} IS NULL", params: []}}

  defp compile_condition({:not_null, {:field, field}}, opts, _offset),
    do: {:ok, %{text: "#{quote_field(field, opts)} IS NOT NULL", params: []}}

  defp compile_condition(predicate, _opts, _offset) do
    {:error,
     Error.new(:invalid_predicate, "unsupported portable DuckDB predicate",
       details: %{predicate: predicate}
     )}
  end

  # Asks once for all the values of a list.
  defp with_known_zone(opts, values) do
    with true <- Enum.any?(values, &match?({:literal, %TypedParam{cast: :session_instant}}, &1)),
         {:ok, session_zone} <- Keyword.fetch(opts, :session_zone) do
      zone = session_zone.()
      Keyword.put(opts, :session_zone, fn -> zone end)
    else
      _not_needed -> opts
    end
  end

  @doc false
  def compile_value(value, opts \\ [], offset \\ 0)

  def compile_value({:literal, {:system, :now}}, _opts, _offset),
    do: {:ok, %{text: "CURRENT_TIMESTAMP", params: []}}

  # A reading in the session's zone binds as the instant that a read binds.
  def compile_value({:literal, %TypedParam{cast: :session_instant} = typed}, opts, offset) do
    case Keyword.fetch(opts, :session_zone) do
      {:ok, session_zone} ->
        with {:ok, zone} <- session_zone.(),
             do: parameter(TypedParam.instant(typed, zone), offset)

      :error ->
        parameter(typed, offset)
    end
  end

  def compile_value({:literal, {:system, :utc_now}}, _opts, _offset),
    do: {:ok, %{text: "(CURRENT_TIMESTAMP AT TIME ZONE 'UTC')", params: []}}

  def compile_value({:literal, value}, _opts, offset), do: parameter(value, offset)

  def compile_value({:context, key}, opts, offset) do
    case fetch_context(Keyword.get(opts, :context, %{}), key) do
      {:ok, value} ->
        parameter(value, offset)

      :error ->
        {:error,
         Error.new(:missing_context, "required write context value is missing",
           details: %{key: key}
         )}
    end
  end

  def compile_value({:field, field}, opts, _offset),
    do: {:ok, %{text: quote_field(field, opts), params: []}}

  def compile_value({kind, _}, _opts, _offset) when kind in [:unsafe_sql, :unsafe_fragment],
    do: {:error, Error.new(:invalid_command, "raw SQL is not allowed in portable writes")}

  def compile_value(value, _opts, offset), do: parameter(value, offset)

  defp compile_assignments(assignments, opts) do
    assignments
    |> Enum.reduce_while({:ok, [], 0}, fn %{field: field, value: value},
                                          {:ok, compiled, offset} ->
      case compile_assignment_value(value, field, opts, offset) do
        {:ok, compiled_value} ->
          assignment = %{
            field: field,
            column: quote_identifier(field),
            text: assignment_text(value, compiled_value, field, opts),
            params: compiled_value.params
          }

          {:cont, {:ok, [assignment | compiled], offset + length(compiled_value.params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, assignments, _offset} -> {:ok, Enum.reverse(assignments)}
      error -> error
    end
  end

  # Normalize once, before binding. Guards reuse these exact parameters instead
  # of asking DuckDB to compare VARCHAR/DOUBLE against the parent's scale.
  defp compile_assignment_value(value, field, opts, offset) do
    type = opts |> Keyword.get(:field_types, %{}) |> fetch_field_type(field)

    with {:ok, value} <- context_value(value, opts),
         {:ok, value} <- check_value(value, field, type, opts),
         {:ok, compiled} <- compile_value(value, opts, offset) do
      if duckdb_type(type) == :decimal do
        case compiled.params do
          [value] -> decimal_parameter(value, offset)
          [] -> {:ok, compiled}
        end
      else
        {:ok, compiled}
      end
    end
  end

  # A Decimal in a guarded field is refused by its guard, which compares it as it is.
  defp check_value({:literal, %Decimal{}} = value, field, type, opts) do
    if opts
       |> Keyword.get(:guards, [])
       |> Enum.any?(&(to_string(&1[:field]) == to_string(field))),
       do: {:ok, value},
       else: WriteValue.check(field, type, value)
  end

  defp check_value(value, field, type, _opts), do: WriteValue.check(field, type, value)

  defp context_value({:context, key} = missing, opts) do
    case fetch_context(Keyword.get(opts, :context, %{}), key) do
      {:ok, value} -> {:ok, {:literal, value}}
      :error -> {:ok, missing}
    end
  end

  defp context_value(value, _opts), do: {:ok, value}

  defp decimal_parameter(nil, offset), do: parameter(nil, offset)

  defp decimal_parameter({coefficient, width, scale}, offset)
       when is_integer(width) and width in 1..38 and is_integer(scale) and scale >= 0 and
              scale <= width do
    with {:ok, coefficient} <- driver_decimal_coefficient(coefficient, width) do
      if abs(coefficient) < Integer.pow(10, width) do
        decimal_parameter(
          Decimal.new(if(coefficient < 0, do: -1, else: 1), abs(coefficient), -scale),
          offset
        )
      else
        invalid_driver_decimal()
      end
    end
  end

  defp decimal_parameter(value, offset) do
    decimal =
      cond do
        is_struct(value, Decimal) ->
          value

        is_integer(value) ->
          if abs(value) >= 100_000_000_000_000_000_000_000_000_000_000_000_000 do
            raise ArgumentError, "decimal integer exceeds supported precision"
          end

          Decimal.new(value)

        is_float(value) ->
          Decimal.from_float(value)

        is_binary(value) ->
          # ASCII whitespace only; the complete trimmed input must be a plain
          # decimal literal. Decimal's parser also accepts spellings we refuse.
          # The trim is a single byte walk from each end (a sub-binary, no
          # regex), and the 1,000-byte limit is checked before any regex or
          # Decimal parse sees the text.
          literal = trim_ascii_whitespace(value)

          if byte_size(literal) > 1_000 do
            raise ArgumentError, "decimal literal exceeds 1000 bytes"
          end

          case Regex.run(
                 ~r/\A([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)\z/,
                 literal,
                 capture: :all_but_first
               ) do
            [literal] -> Decimal.new(literal, max_digits: :infinity, max_exponent: :infinity)
            _ -> raise ArgumentError, "invalid decimal literal"
          end

        true ->
          raise ArgumentError, "invalid decimal value"
      end

    parameter(normalize_zero(decimal), offset)
  rescue
    ArgumentError ->
      {:error,
       Error.new(:invalid_value, "DuckDB decimal write value is not representable",
         details: %{adapter: :duckdb, reason: :parameter_unbindable}
       )}
  end

  # Zero has no precision, so any exponent passes the precision check, but
  # binding it writes every exponent digit as text (Decimal refuses past
  # 6,178). Zeros whose exponent DuckDB cannot carry as a scale become plain
  # zero, as zeros with smaller exponents already store. Constant time.
  defp normalize_zero(%Decimal{sign: sign, coef: 0, exp: exponent})
       when exponent > 0 or exponent < -38,
       do: %Decimal{sign: sign, coef: 0, exp: 0}

  defp normalize_zero(decimal), do: decimal

  # Linear in the input: each byte is looked at at most once from each end.
  defp trim_ascii_whitespace(value) do
    leading = leading_ascii_whitespace(value, 0)
    rest = binary_part(value, leading, byte_size(value) - leading)
    trailing = trailing_ascii_whitespace(rest, byte_size(rest))
    binary_part(rest, 0, trailing)
  end

  defp leading_ascii_whitespace(<<byte, rest::binary>>, count)
       when byte in 9..13 or byte == 32,
       do: leading_ascii_whitespace(rest, count + 1)

  defp leading_ascii_whitespace(_value, count), do: count

  defp trailing_ascii_whitespace(_value, 0), do: 0

  defp trailing_ascii_whitespace(value, size) do
    byte = :binary.at(value, size - 1)

    if byte in 9..13 or byte == 32,
      do: trailing_ascii_whitespace(value, size - 1),
      else: size
  end

  defp driver_decimal_coefficient(coefficient, width)
       when is_integer(coefficient) and width in 1..9,
       do: {:ok, coefficient}

  defp driver_decimal_coefficient(coefficient, width)
       when is_integer(coefficient) and width in 10..18 do
    {:error,
     Error.new(
       :invalid_value,
       "DuckDB driver cannot return decimal widths 10 to 18 exactly; " <>
         "pass the value itself or declare the key with 19 or more digits",
       details: %{adapter: :duckdb, reason: :inexact_driver_decimal, width: width}
     )}
  end

  defp driver_decimal_coefficient({lower, upper}, width)
       when width in 19..38 and is_integer(lower) and lower >= 0 and
              lower <= 18_446_744_073_709_551_615 and is_integer(upper) and
              upper >= -9_223_372_036_854_775_808 and upper <= 9_223_372_036_854_775_807 do
    # Duckdbex decimal limbs are {unsigned lower, signed upper}, unlike its
    # ordinary HUGEINT tuples. Reconstruct the signed coefficient exactly.
    {:ok, upper * 18_446_744_073_709_551_616 + lower}
  end

  defp driver_decimal_coefficient(_coefficient, _width), do: invalid_driver_decimal()

  defp invalid_driver_decimal do
    {:error,
     Error.new(:invalid_value, "DuckDB decimal driver tuple is malformed",
       details: %{adapter: :duckdb, reason: :parameter_unbindable}
     )}
  end

  # A guard proves the referenced row exists. A guard that names
  # `tenant_field` must also carry `tenant_value`; the referenced row must then
  # belong to that tenant. Its columns are qualified by a subquery alias so a
  # column missing from the referenced relation fails instead of resolving to
  # the outer write target. Placeholders are numbered from `offset` (every
  # parameter that precedes the guard) instead of being renumbered as text,
  # which would also rewrite placeholder-like text inside quoted names.
  defp compile_foreign_key_guards(metadata, assignments, offset \\ nil) do
    metadata
    |> ReferenceGuards.before()
    |> Enum.reduce_while(
      {:ok, [], [], offset || assignment_parameter_count(assignments)},
      fn guard, {:ok, texts, params, offset} ->
        with %{field: field, relation: relation, target_field: target_field} <- guard,
             %{params: [value]} <-
               Enum.find(assignments, &(to_string(&1.field) == to_string(field))),
             true <- valid_ref?(relation) and valid_ref?(target_field),
             {:ok, tenant} <- foreign_key_guard_tenant(guard),
             {:ok, presence} <- guard_presence(guard, tenant),
             {:ok, parameter} <- parameter(value, offset),
             {:ok, exact_double?} <- validate_guarded_decimal(value, field, metadata) do
          # A Decimal guard must compare the original exact value, never the
          # rounded/coerced assignment cast. Other values retain the original
          # declared-type-only guard SQL (no inferred guard cast).
          comparison =
            if is_struct(value, Decimal) do
              &decimal_guard_comparison(&1, parameter.text, exact_double?)
            else
              guard_value =
                cast_assignment(
                  parameter.text,
                  field,
                  [field_types: Map.get(metadata, :field_types, %{})],
                  []
                )

              &"#{&1} = #{guard_value}"
            end

          case foreign_key_guard_text(
                 presence,
                 relation,
                 target_field,
                 comparison,
                 value,
                 tenant,
                 offset
               ) do
            {:ok, text, guard_params} ->
              {:cont,
               {:ok, [text | texts], params ++ guard_params, offset + length(guard_params)}}

            {:error, _} = error ->
              {:halt, error}
          end
        else
          {:error, %Error{}} = error ->
            {:halt, error}

          _ ->
            {:halt,
             {:error,
              Error.new(
                :invalid_foreign_key_guard,
                "foreign-key guard must reference an assigned scalar value",
                details: %{guard: guard}
              )}}
        end
      end
    )
    |> case do
      {:ok, [], [], _offset} ->
        {:ok, %{text: nil, params: []}}

      {:ok, texts, params, _offset} ->
        {:ok, %{text: texts |> Enum.reverse() |> Enum.join(" AND "), params: params}}

      error ->
        error
    end
  end

  # The exact guard alone cannot prevent a destination cast from losing
  # information (DOUBLE comparisons can coerce the Decimal too). Refuse these
  # conversions before execution, only for Decimal values on guarded fields.
  # Returns whether the Decimal is exactly a double, for the guard.
  defp validate_guarded_decimal(%Decimal{} = value, field, metadata) do
    type = fetch_field_type(Map.get(metadata, :field_types, %{}), field) |> duckdb_type()
    # One pass over the coefficient's digits; everything below works on at
    # most 38 significant digits.
    value = significant_decimal(value)
    {numerator, denominator} = decimal_ratio(value)
    exact_double? = exact_double?(value, numerator, denominator)

    exact? =
      case type do
        "INTEGER" ->
          denominator == 1 and numerator in -2_147_483_648..2_147_483_647

        "BIGINT" ->
          denominator == 1 and numerator in -9_223_372_036_854_775_808..9_223_372_036_854_775_807

        "BOOLEAN" ->
          denominator == 1 and numerator in [0, 1]

        "DOUBLE" ->
          exact_double?

        type when type in [nil, :decimal, "VARCHAR"] ->
          true

        _ ->
          false
      end

    if exact? do
      {:ok, exact_double?}
    else
      {:error,
       Error.new(:invalid_value, "guarded Decimal is not exactly representable by the field type",
         details: %{adapter: :duckdb, reason: :inexact_guarded_decimal, field: field, type: type}
       )}
    end
  end

  defp validate_guarded_decimal(_value, _field, _metadata), do: {:ok, nil}

  # Called only after parameter/2 accepted the value (finite, at most 38
  # significant digits and scale), so the float conversion is bounded.
  defp exact_double?(%Decimal{coef: 0}, _numerator, _denominator), do: true

  defp exact_double?(%Decimal{} = value, numerator, denominator) do
    {float_numerator, float_denominator} = value |> Decimal.to_float() |> Float.ratio()
    numerator * float_denominator == float_numerator * denominator
  end

  # The compiler does not know the parent key column's type, and DuckDB
  # chooses the comparison type from both sides: a VARCHAR key would be cast
  # to the Decimal's DECIMAL(38,s) (rounding it, and failing on non-numeric
  # keys), and a DOUBLE/FLOAT key would compare the Decimal as a double.
  # typeof/1 is bound to a constant for the column, so DuckDB folds the CASE
  # to a single branch (and without folding, evaluates only the branch every
  # row takes):
  #
  #   * VARCHAR: text equality with DuckDB's own text of the exact Decimal,
  #     the same text a string field stores. No cast of the key.
  #   * DOUBLE/FLOAT: only a Decimal that is exactly a double can match, and
  #     it is compared as that double (decimal text to DOUBLE is correctly
  #     rounded, so the conversion is exact). Any other Decimal is refused.
  #   * any other type: the exact DECIMAL comparison, unchanged.
  defp decimal_guard_comparison(column, decimal, exact_double?) do
    double =
      if exact_double?,
        do: "#{column} = CAST(CAST(#{decimal} AS VARCHAR) AS DOUBLE)",
        else: "false"

    IO.iodata_to_binary([
      "CASE typeof(#{column}) ",
      "WHEN 'VARCHAR' THEN CAST(#{column} AS VARCHAR) = CAST(#{decimal} AS VARCHAR) ",
      "WHEN 'DOUBLE' THEN #{double} ",
      "WHEN 'FLOAT' THEN #{double} ",
      "ELSE #{column} = #{decimal} END"
    ])
  end

  # parameter/2 has already checked that the normalized precision and scale
  # fit DuckDB. Strip coefficient zeros once before constructing bounded powers.
  defp significant_decimal(%Decimal{coef: 0} = value), do: value

  defp significant_decimal(%Decimal{coef: coefficient, exp: exponent} = value) do
    digits = Integer.to_string(coefficient)
    significant = String.trim_trailing(digits, "0")

    %Decimal{
      value
      | coef: String.to_integer(significant),
        exp: exponent + byte_size(digits) - byte_size(significant)
    }
  end

  defp decimal_ratio(%Decimal{coef: 0}), do: {0, 1}

  defp decimal_ratio(%Decimal{sign: sign, coef: coefficient, exp: exponent}) do
    numerator = sign * coefficient

    if exponent < 0,
      do: {numerator, Integer.pow(10, -exponent)},
      else: {numerator * Integer.pow(10, exponent), 1}
  end

  defp foreign_key_guard_tenant(guard) do
    case {Map.fetch(guard, :tenant_field), Map.get(guard, :tenant_value)} do
      {:error, _value} ->
        {:ok, nil}

      {{:ok, tenant_field}, tenant_value} when not is_nil(tenant_value) ->
        if valid_ref?(tenant_field), do: {:ok, {tenant_field, guard}}, else: :error

      _invalid ->
        :error
    end
  end

  defp foreign_key_guard_text(:required, relation, target_field, comparison, value, nil, _offset) do
    {:ok,
     "EXISTS (SELECT 1 FROM #{quote_relation(relation)} WHERE " <>
       "#{comparison.(quote_identifier(target_field))})", [value]}
  end

  defp foreign_key_guard_text(
         presence,
         relation,
         target_field,
         comparison,
         value,
         {tenant_field, guard},
         offset
       ) do
    alias_name = quote_identifier("selecto_fk_parent")
    tenant_column = "#{alias_name}.#{quote_identifier(tenant_field)}"

    with {:ok, scope, tenants} <- tenant_equalities(tenant_column, guard, offset + 1) do
      {:ok,
       guard_exists(
         presence,
         "SELECT 1 FROM #{quote_relation(relation)} AS #{alias_name}",
         comparison.("#{alias_name}.#{quote_identifier(target_field)}"),
         scope
       ), [value | tenants]}
    end
  end

  defp guard_presence(guard, tenant) do
    case Map.get(guard, :presence, :required) do
      :required -> {:ok, :required}
      :optional when not is_nil(tenant) -> {:ok, :optional}
      _invalid -> :error
    end
  end

  # A guard with `presence: :optional` takes a missing row, but none of the key
  # that is not the tenant's.
  defp guard_exists(:required, from, key, scope), do: "EXISTS (#{from} WHERE #{key} AND #{scope})"

  defp guard_exists(:optional, from, key, scope),
    do: "NOT EXISTS (#{from} WHERE #{key} AND NOT COALESCE(#{scope}, FALSE))"

  defp tenant_equalities(column, %{tenant_value: tenant} = guard, offset) do
    exact? = Map.get(guard, :tenant_exact, true) in [true, :server]

    # The second value of an exact comparison is bound after the first (with_same_bytes/5).
    width = if exact?, do: 2, else: 1

    tenant
    |> List.wrap()
    |> Enum.with_index(&{&1, offset + &2 * width})
    |> Enum.reduce_while({:ok, []}, fn {tenant, index}, {:ok, texts} ->
      with {:ok, value} <- parameter(tenant, index),
           {:ok, again} <- parameter(tenant, index + 1) do
        {:cont, {:ok, [equality(column, value.text, again.text, exact?) | texts]}}
      else
        {:error, _error} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, texts} ->
        tenants = tenant |> List.wrap() |> Enum.flat_map(&List.duplicate(&1, width))
        {:ok, texts |> Enum.reverse() |> any_of(), tenants}

      error ->
        error
    end
  end

  defp equality(column, value, again, true),
    do: "(#{column} = #{value} AND #{same_bytes(column, again)})"

  defp equality(column, value, _again, false), do: "#{column} = #{value}"

  defp any_of([text]), do: text
  defp any_of(texts), do: "(#{Enum.join(texts, " OR ")})"

  defp compile_predicate_list([], _separator, _opts, _offset),
    do: {:error, Error.new(:invalid_predicate, "boolean predicate groups must not be empty")}

  defp compile_predicate_list(predicates, separator, opts, offset) do
    predicates
    |> Enum.reduce_while({:ok, [], [], offset}, fn predicate, {:ok, texts, params, next} ->
      case compile_predicate(predicate, opts, next) do
        {:ok, compiled} ->
          {:cont,
           {:ok, [compiled.text | texts], params ++ compiled.params,
            next + length(compiled.params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, texts, params, _next} ->
        {:ok,
         %{text: "(" <> (texts |> Enum.reverse() |> Enum.join(separator)) <> ")", params: params}}

      error ->
        error
    end
  end

  defp compile_returning(:none), do: {:ok, ""}
  defp compile_returning(:all), do: {:ok, " RETURNING *"}

  defp compile_returning(fields) when is_list(fields),
    do: {:ok, " RETURNING " <> Enum.map_join(fields, ", ", &quote_identifier/1)}

  defp compile_returning(value),
    do:
      {:error,
       Error.new(:invalid_command, "invalid returning specification",
         details: %{returning: value}
       )}

  defp compile_conflict_target(metadata) do
    case Map.get(metadata, :conflict_target) do
      fields when is_list(fields) and fields != [] ->
        if Enum.all?(fields, &valid_ref?/1),
          do: {:ok, Enum.map_join(fields, ", ", &quote_identifier/1)},
          else: {:error, Error.new(:invalid_command, "upsert conflict target is invalid")}

      _ ->
        {:error, Error.new(:invalid_command, "upsert requires a non-empty conflict target")}
    end
  end

  defp compile_upsert_update_fields(metadata, assignments) do
    case Map.fetch(metadata, :upsert_update_fields) do
      {:ok, fields} when is_list(fields) ->
        normalized = Enum.map(fields, &to_string/1)
        assigned = MapSet.new(assignments, &to_string(&1.field))

        cond do
          not Enum.all?(fields, &valid_ref?/1) ->
            invalid_upsert_fields(fields, :invalid_field)

          length(normalized) != MapSet.size(MapSet.new(normalized)) ->
            invalid_upsert_fields(fields, :duplicate_field)

          Enum.any?(normalized, &(not MapSet.member?(assigned, &1))) ->
            invalid_upsert_fields(fields, :field_not_assigned)

          true ->
            requested = MapSet.new(normalized)
            {:ok, Enum.filter(assignments, &MapSet.member?(requested, to_string(&1.field)))}
        end

      _ ->
        {:error,
         Error.new(:invalid_command, "upsert requires a domain-governed update field list")}
    end
  end

  defp invalid_upsert_fields(fields, reason),
    do:
      {:error,
       Error.new(:invalid_command, "invalid domain-governed upsert update field list",
         details: %{fields: fields, reason: reason}
       )}

  defp compile_conflict_action([]), do: "DO NOTHING"

  defp compile_conflict_action(assignments) do
    set = Enum.map_join(assignments, ", ", &"#{&1.column} = EXCLUDED.#{&1.column}")
    "DO UPDATE SET " <> set
  end

  defp require_assignments([], operation),
    do: {:error, Error.new(:invalid_command, "#{operation} requires at least one assignment")}

  defp require_assignments(_assignments, _operation), do: :ok

  defp assignment_parts(assignments),
    do:
      {Enum.map(assignments, & &1.column), Enum.map(assignments, & &1.text),
       Enum.flat_map(assignments, & &1.params)}

  defp assignment_parameter_count(assignments),
    do: assignments |> Enum.flat_map(& &1.params) |> length()

  defp with_field_types(opts, metadata),
    do:
      %{metadata: metadata}
      |> predicate_opts(opts)
      |> Keyword.put(:field_types, Map.get(metadata, :field_types, %{}))
      |> Keyword.put(:guards, Map.get(metadata, :foreign_key_guards, []))
      |> Keyword.put(
        :infer_assignment_types?,
        Map.get(metadata, :foreign_key_guards, []) != []
      )

  # A datetime without a zone keeps its digits: in a cast to TIMESTAMPTZ it would
  # pass through the session's zone, where some local times do not exist. One
  # that is read in that zone has its cast already.
  defp assignment_text({:literal, %NaiveDateTime{}}, compiled, _field, _opts),
    do: "(SELECT CAST(#{compiled.text} AS TIMESTAMP))"

  defp assignment_text({:literal, %TypedParam{cast: cast}}, compiled, _field, _opts)
       when cast in [:session_instant, :session_seconds, :session_milliseconds],
       do: compiled.text

  defp assignment_text(_value, compiled, field, opts),
    do: cast_assignment(compiled.text, field, opts, compiled.params)

  defp declared_type(field, opts),
    do: opts |> Keyword.get(:field_types, %{}) |> fetch_field_type(field) |> duckdb_type()

  defp cast_assignment(text, field, opts, params) do
    declared_type = declared_type(field, opts)

    inferred_type =
      if Keyword.get(opts, :infer_assignment_types?, false),
        do: inferred_parameter_type(params)

    # A logical decimal has no column precision/scale. Casting it to bare
    # DECIMAL would impose DuckDB's DECIMAL(18,3) before storage/comparison.
    # Declared decimal scalar inputs have already become exact Decimal
    # placeholders; expressions retain the database expression type.
    type =
      if declared_type == :decimal,
        do: inferred_parameter_type(params),
        else: declared_type || inferred_type

    case type do
      nil -> text
      # Keep the parameter's declared type visible to Duckdbex. DuckDB can
      # otherwise optimize a cast into the destination column and leave an
      # unresolved parameter type (for example INTEGER into a BIGINT column).
      # A scalar SELECT preserves the cast without widening its semantics.
      type -> "(SELECT CAST(#{text} AS #{type}))"
    end
  end

  defp inferred_parameter_type([value]) when is_integer(value), do: "BIGINT"
  defp inferred_parameter_type([value]) when is_float(value), do: "DOUBLE"
  defp inferred_parameter_type([value]) when is_boolean(value), do: "BOOLEAN"
  defp inferred_parameter_type([value]) when is_binary(value), do: "VARCHAR"
  defp inferred_parameter_type([%Date{}]), do: "DATE"
  defp inferred_parameter_type([%NaiveDateTime{}]), do: "TIMESTAMP"
  defp inferred_parameter_type([%DateTime{}]), do: "TIMESTAMPTZ"
  defp inferred_parameter_type([nil]), do: "VARCHAR"
  defp inferred_parameter_type(_params), do: nil

  defp fetch_field_type(types, field) when is_map_key(types, field), do: Map.fetch!(types, field)

  defp fetch_field_type(types, field) when is_map(types) do
    Enum.find_value(types, fn {candidate, type} ->
      if to_string(candidate) == to_string(field), do: type
    end)
  end

  defp fetch_field_type(_types, _field), do: nil

  defp duckdb_type(type) when type in [:integer, "integer"], do: "INTEGER"
  defp duckdb_type(type) when type in [:bigint, "bigint"], do: "BIGINT"
  defp duckdb_type(type) when type in [:float, "float"], do: "DOUBLE"
  defp duckdb_type(type) when type in [:decimal, "decimal", :numeric, "numeric"], do: :decimal
  defp duckdb_type(type) when type in [:string, "string", :text, "text"], do: "VARCHAR"
  defp duckdb_type(type) when type in [:boolean, "boolean"], do: "BOOLEAN"
  defp duckdb_type(type) when type in [:date, "date"], do: "DATE"

  defp duckdb_type(type) when type in [:datetime, "datetime", :naive_datetime, "naive_datetime"],
    do: "TIMESTAMP"

  defp duckdb_type(type) when type in [:utc_datetime, "utc_datetime"], do: "TIMESTAMPTZ"
  defp duckdb_type(type) when type in [:uuid, "uuid", :binary_id, "binary_id"], do: "UUID"
  defp duckdb_type(_type), do: nil

  defp parameter(%TypedParam{cast: :decimal, value: value} = typed, offset) do
    with {:ok, compiled} <- parameter(value, offset) do
      {:ok, %{compiled | text: typed |> TypedParam.sql(compiled.text) |> IO.iodata_to_binary()}}
    end
  end

  defp parameter(%TypedParam{value: value} = typed, offset) do
    placeholder = SelectoDBDuckDB.Adapter.parameter_placeholder(offset + 1, typed)
    {:ok, %{text: typed |> TypedParam.sql(placeholder) |> IO.iodata_to_binary(), params: [value]}}
  end

  defp parameter(value, offset) do
    text = SelectoDBDuckDB.Adapter.parameter_placeholder(offset + 1, value)
    {:ok, %{text: IO.iodata_to_binary(text), params: [value]}}
  rescue
    ArgumentError ->
      {:error,
       Error.new(:invalid_value, "DuckDB write parameter is not representable",
         details: %{adapter: :duckdb, reason: :parameter_unbindable}
       )}
  end

  defp map_commands(commands, fun) do
    Enum.reduce_while(commands, {:ok, []}, fn command, {:ok, statements} ->
      case fun.(command) do
        {:ok, statement} -> {:cont, {:ok, statements ++ [statement]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  @doc false
  def quote_relation(relation),
    do: relation |> to_string() |> String.split(".") |> Enum.map_join(".", &quote_identifier/1)

  defp quote_identifier(identifier),
    do: identifier |> to_string() |> String.replace("\"", "\"\"") |> then(&"\"#{&1}\"")

  defp quote_field(field, opts) do
    case Keyword.get(opts, :predicate_relation_alias) do
      nil -> quote_identifier(field)
      alias_name -> quote_identifier(alias_name) <> "." <> quote_identifier(field)
    end
  end

  defp valid_ref?(value) when is_atom(value), do: not is_nil(value)
  defp valid_ref?(value) when is_binary(value), do: String.trim(value) != ""
  defp valid_ref?(_value), do: false

  defp fetch_context(context, key) when is_map(context) do
    cond do
      Map.has_key?(context, key) ->
        {:ok, Map.fetch!(context, key)}

      is_atom(key) and Map.has_key?(context, Atom.to_string(key)) ->
        {:ok, Map.fetch!(context, Atom.to_string(key))}

      true ->
        case Enum.find(context, fn {context_key, _value} ->
               is_atom(context_key) and Atom.to_string(context_key) == to_string(key)
             end) do
          {_key, value} -> {:ok, value}
          nil -> :error
        end
    end
  end

  defp fetch_context(_context, _key), do: :error
end
