defmodule SelectoDBDuckDB.Files do
  @moduledoc """
  Governed Parquet and CSV access for DuckDB.

  Every path is confined to a root directory the caller names with the
  `:root` option. A path is resolved against the root, with `..` and every
  symbolic link followed, and refused unless the file it reaches lies inside
  the root. URLs (`s3://`, `https://`, ...) and control characters are
  refused. Options are an allowlist; values are validated and rendered by
  this module, never copied into SQL as text.

      {:ok, relation} = SelectoDBDuckDB.Files.read_parquet("sales.parquet", root: dir)
      Adapter.execute(conn, "SELECT region, sum(amount) FROM " <> relation <> " GROUP BY 1", [], [])

      {:ok, %{rows: 1_000}} =
        SelectoDBDuckDB.Files.copy_to(conn, "SELECT * FROM sales WHERE year = $1", [2026],
          "sales_2026.parquet", root: dir, format: :parquet, compression: :zstd)

  Reads of the files go through the adapter's ordinary read path, so their
  DECIMAL columns come back exact.

  Errors are `{:error, %Selecto.Error{type: :validation_error}}` with
  `details.reason` naming the refusal.
  """

  alias SelectoDBDuckDB.{Adapter, SQLText, TypeText}

  @compressions ~w(uncompressed snappy gzip zstd lz4 lz4_raw brotli)a
  @max_path 4_096

  @parquet_read_options %{
    binary_as_string: :boolean,
    filename: :boolean,
    file_row_number: :boolean,
    hive_partitioning: :boolean,
    union_by_name: :boolean
  }

  @csv_read_options %{
    header: :boolean,
    auto_detect: :boolean,
    all_varchar: :boolean,
    union_by_name: :boolean,
    filename: :boolean,
    delim: :char,
    quote: :char,
    escape: :char,
    skip: :non_neg_integer,
    sample_size: :sample_size,
    nullstr: :text,
    dateformat: :text,
    timestampformat: :text,
    columns: :columns
  }

  @doc """
  A `read_parquet(...)` relation for a FROM clause.

  `path` may hold `*` and `?` wildcards in its last segment; they are
  expanded here and each matching file is checked, so DuckDB reads an
  explicit list. Options: `:root` (required), `:binary_as_string`,
  `:filename`, `:file_row_number`, `:hive_partitioning`, `:union_by_name`
  (booleans).
  """
  def read_parquet(path, opts \\ []),
    do: read_relation("read_parquet", path, opts, @parquet_read_options)

  @doc """
  A `read_csv(...)` relation for a FROM clause.

  Options: `:root` (required); booleans `:header`, `:auto_detect`,
  `:all_varchar`, `:union_by_name`, `:filename`; one-character strings
  `:delim`, `:quote`, `:escape`; `:skip` (non-negative integer),
  `:sample_size` (positive integer or -1), `:nullstr`, `:dateformat`,
  `:timestampformat` (strings) and `:columns`, a list of `{name, type}`
  with DuckDB type text such as `"DECIMAL(12,2)"`.
  """
  def read_csv(path, opts \\ []), do: read_relation("read_csv", path, opts, @csv_read_options)

  @doc """
  Runs `COPY (query) TO path (FORMAT ...)`.

  `query` must be a single read query; its parameters are bound as in
  `Adapter.execute/4`. Returns `{:ok, %{rows: written, path: path}}`.

  Options: `:root` (required), `:format` (`:parquet`, the default, or
  `:csv`), `:overwrite` (default `false`: an existing file is refused).
  Parquet: `:compression` (#{Enum.map_join(@compressions, ", ", &inspect/1)}),
  `:row_group_size` (positive integer). CSV: `:header` (boolean, default
  `true`), `:delimiter` (one character).
  """
  def copy_to(connection, query, params, path, opts \\ []) do
    with {:ok, root} <- root(opts),
         {:ok, format} <- format(Keyword.get(opts, :format, :parquet)),
         {:ok, options} <- copy_options(format, opts),
         {:ok, body} <- read_query(query),
         {:ok, target} <- write_target(path, root, Keyword.get(opts, :overwrite, false)) do
      sql = "COPY (\n" <> body <> "\n) TO " <> literal(target) <> " (" <> options <> ")"

      case Adapter.execute(connection, sql, params, []) do
        {:ok, %{num_rows: rows}} -> {:ok, %{rows: rows, path: target}}
        {:ok, %{rows: [[rows]]}} -> {:ok, %{rows: rows, path: target}}
        {:error, _reason} = error -> error
      end
    end
  end

  defp read_relation(function, path, opts, allowed) do
    with {:ok, root} <- root(opts),
         {:ok, files} <- read_targets(path, root),
         {:ok, rendered} <- options(Keyword.delete(opts, :root), allowed) do
      files =
        case files do
          [file] -> literal(file)
          files -> "[" <> Enum.map_join(files, ", ", &literal/1) <> "]"
        end

      {:ok, function <> "(" <> Enum.join([files | rendered], ", ") <> ")"}
    end
  end

  ## Paths

  defp root(opts) do
    case Keyword.fetch(opts, :root) do
      {:ok, root} when is_binary(root) and root != "" ->
        with :ok <- plain_path(root, :invalid_root),
             {:ok, real} <- real_path(Path.expand(root)),
             true <- File.dir?(real) do
          {:ok, real}
        else
          _ -> refused(:invalid_root, "the root must be an existing directory")
        end

      _ ->
        refused(:root_required, "file access requires a :root directory")
    end
  end

  defp read_targets(path, root) do
    with :ok <- plain_path(path, :invalid_path),
         expanded = Path.expand(path, root),
         {:ok, candidates} <- candidates(expanded),
         {:ok, files} <- confine_all(candidates, root) do
      case files do
        [] -> refused(:file_not_found, "no file matches the path")
        files -> {:ok, files}
      end
    end
  end

  # Wildcards only in the last segment, expanded to existing regular files.
  defp candidates(expanded) do
    directory = Path.dirname(expanded)
    name = Path.basename(expanded)

    cond do
      String.contains?(directory, ["*", "?"]) ->
        refused(:invalid_path, "wildcards are allowed in the file name only")

      String.contains?(name, ["*", "?"]) ->
        {:ok, expanded |> Path.wildcard(match_dot: false) |> Enum.sort()}

      true ->
        {:ok, [expanded]}
    end
  end

  defp confine_all(candidates, root) do
    Enum.reduce_while(candidates, {:ok, []}, fn candidate, {:ok, acc} ->
      with {:ok, real} <- real_path(candidate),
           :ok <- inside(real, root),
           :ok <- regular_file(real) do
        {:cont, {:ok, [real | acc]}}
      else
        {:error, _} = error -> {:halt, error}
        _ -> {:halt, refused(:file_not_found, "the file does not exist")}
      end
    end)
    |> case do
      {:ok, files} -> {:ok, Enum.reverse(files)}
      error -> error
    end
  end

  defp write_target(path, root, overwrite) when is_boolean(overwrite) do
    with :ok <- plain_path(path, :invalid_path),
         expanded = Path.expand(path, root),
         false <- String.contains?(expanded, ["*", "?"]),
         {:ok, directory} <- real_path(Path.dirname(expanded)),
         true <- File.dir?(directory),
         target = Path.join(directory, Path.basename(expanded)),
         :ok <- inside(target, root),
         :ok <- writable(target, overwrite) do
      {:ok, target}
    else
      {:error, _} = error -> error
      _ -> refused(:invalid_path, "the target's directory must exist inside the root")
    end
  end

  defp write_target(_path, _root, _overwrite),
    do: refused(:invalid_option, "overwrite must be a boolean")

  defp writable(target, overwrite) do
    case File.lstat(target) do
      {:error, :enoent} ->
        :ok

      {:ok, %File.Stat{type: :regular}} when overwrite ->
        :ok

      {:ok, %File.Stat{type: :regular}} ->
        refused(:file_exists, "the target exists; pass overwrite: true to replace it")

      {:ok, _stat} ->
        refused(:invalid_path, "the target must be a regular file")

      {:error, _reason} ->
        refused(:invalid_path, "the target cannot be inspected")
    end
  end

  defp regular_file(real) do
    case File.stat(real) do
      {:ok, %File.Stat{type: :regular}} -> :ok
      _ -> refused(:file_not_found, "the file does not exist")
    end
  end

  defp inside(real, root) do
    if real == root or String.starts_with?(real, String.trim_trailing(root, "/") <> "/"),
      do: :ok,
      else: refused(:path_outside_root, "the path leaves the root directory")
  end

  # A local path: text without control characters or a URL scheme.
  defp plain_path(path, reason) when is_binary(path) do
    cond do
      path == "" or byte_size(path) > @max_path or not String.valid?(path) ->
        refused(reason, "the path is empty, too long or not UTF-8")

      String.match?(path, ~r/[\x00-\x1f\x7f]/u) ->
        refused(reason, "the path holds a control character")

      String.match?(path, ~r/\A[A-Za-z][A-Za-z0-9+.\-]*:/) ->
        refused(reason, "only local paths are allowed")

      String.contains?(path, ["[", "]", "{", "}"]) ->
        refused(reason, "the path holds glob syntax other than * and ?")

      true ->
        :ok
    end
  end

  defp plain_path(_path, reason), do: refused(reason, "the path must be a string")

  # The absolute path with every symbolic link resolved; `:error` when a
  # component does not exist or links loop.
  defp real_path(path), do: resolve(Path.split(path), [], 0)

  defp resolve(_components, _resolved, depth) when depth > 40, do: :error
  defp resolve([], resolved, _depth), do: {:ok, Path.join(Enum.reverse(resolved))}

  defp resolve([component | rest], resolved, depth) do
    current = Path.join(Enum.reverse([component | resolved]))

    case File.read_link(current) do
      {:ok, target} ->
        base = Path.join(Enum.reverse(resolved))

        target
        |> Path.expand(if(base == "", do: "/", else: base))
        |> Path.split()
        |> Kernel.++(rest)
        |> resolve([], depth + 1)

      {:error, :einval} ->
        resolve(rest, [component | resolved], depth)

      {:error, _reason} ->
        if File.exists?(current), do: resolve(rest, [component | resolved], depth), else: :error
    end
  end

  defp literal(text), do: "'" <> String.replace(text, "'", "''") <> "'"

  ## Options

  defp options(opts, allowed) do
    Enum.reduce_while(opts, {:ok, []}, fn {key, value}, {:ok, acc} ->
      with {:ok, kind} <- Map.fetch(allowed, key),
           {:ok, rendered} <- option_value(kind, value) do
        {:cont, {:ok, [Atom.to_string(key) <> " = " <> rendered | acc]}}
      else
        :error -> {:halt, refused(:invalid_option, "unknown option #{inspect(key)}")}
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, rendered} -> {:ok, Enum.reverse(rendered)}
      error -> error
    end
  end

  defp option_value(:boolean, value) when is_boolean(value), do: {:ok, to_string(value)}

  defp option_value(:non_neg_integer, value) when is_integer(value) and value >= 0,
    do: {:ok, Integer.to_string(value)}

  defp option_value(:sample_size, value) when is_integer(value) and (value > 0 or value == -1),
    do: {:ok, Integer.to_string(value)}

  defp option_value(:char, value) when is_binary(value) do
    if String.length(value) == 1 and not String.match?(value, ~r/[\x00-\x1f\x7f]/u),
      do: {:ok, literal(value)},
      else: refused(:invalid_option, "expected one printable character")
  end

  defp option_value(:text, value) when is_binary(value) do
    if String.valid?(value) and not String.match?(value, ~r/[\x00-\x1f\x7f]/u),
      do: {:ok, literal(value)},
      else: refused(:invalid_option, "expected printable text")
  end

  defp option_value(:columns, [_ | _] = columns) do
    columns
    |> Enum.reduce_while({:ok, []}, fn
      {name, type}, {:ok, acc} when is_binary(name) and is_binary(type) ->
        with {:ok, name} <- option_value(:text, name),
             {:ok, type} <- column_type(type) do
          {:cont, {:ok, [name <> ": " <> literal(type) | acc]}}
        else
          {:error, _} = error -> {:halt, error}
        end

      _column, _acc ->
        {:halt, refused(:invalid_option, "columns must be {name, type} strings")}
    end)
    |> case do
      {:ok, entries} -> {:ok, "{" <> Enum.join(Enum.reverse(entries), ", ") <> "}"}
      error -> error
    end
  end

  defp option_value(_kind, _value), do: refused(:invalid_option, "invalid option value")

  # A DuckDB type name as this adapter reads type text, rendered back.
  defp column_type(type) do
    with true <- String.match?(type, ~r/\A[A-Za-z0-9_(), \[\]"]+\z/),
         {:ok, parsed} <- TypeText.parse(String.upcase(type)) do
      {:ok, TypeText.render(parsed)}
    else
      _ -> refused(:invalid_option, "invalid column type")
    end
  end

  defp format(format) when format in [:parquet, :csv], do: {:ok, format}
  defp format(_format), do: refused(:invalid_option, "format must be :parquet or :csv")

  defp copy_options(:parquet, opts) do
    with :ok <- only(opts, [:root, :format, :overwrite, :compression, :row_group_size]),
         {:ok, compression} <- compression(Keyword.get(opts, :compression, :snappy)),
         {:ok, row_group} <- row_group_size(Keyword.get(opts, :row_group_size)) do
      {:ok, Enum.join(["FORMAT PARQUET", "COMPRESSION " <> compression | row_group], ", ")}
    end
  end

  defp copy_options(:csv, opts) do
    with :ok <- only(opts, [:root, :format, :overwrite, :header, :delimiter]),
         {:ok, header} <- option_value(:boolean, Keyword.get(opts, :header, true)),
         {:ok, delimiter} <- option_value(:char, Keyword.get(opts, :delimiter, ",")) do
      {:ok, "FORMAT CSV, HEADER " <> header <> ", DELIMITER " <> delimiter}
    end
  end

  defp only(opts, allowed) do
    case Enum.find(Keyword.keys(opts), &(&1 not in allowed)) do
      nil -> :ok
      key -> refused(:invalid_option, "unknown option #{inspect(key)}")
    end
  end

  defp compression(value) when value in @compressions,
    do: {:ok, value |> Atom.to_string() |> String.upcase()}

  defp compression(_value), do: refused(:invalid_option, "unsupported compression")

  defp row_group_size(nil), do: {:ok, []}

  defp row_group_size(value) when is_integer(value) and value > 0,
    do: {:ok, ["ROW_GROUP_SIZE " <> Integer.to_string(value)]}

  defp row_group_size(_value), do: refused(:invalid_option, "row_group_size must be positive")

  defp read_query(query) when is_binary(query) or is_list(query) do
    case SQLText.read_body(IO.iodata_to_binary(query)) do
      {:read, body} -> {:ok, body}
      :other -> refused(:invalid_query, "COPY exports one read query")
    end
  end

  defp read_query(_query), do: refused(:invalid_query, "COPY exports one read query")

  defp refused(reason, message) do
    {:error,
     Selecto.Error.validation_error("DuckDB file access refused: " <> message, %{
       adapter: :duckdb,
       reason: reason
     })}
  end
end
