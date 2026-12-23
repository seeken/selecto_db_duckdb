defmodule SelectoDBDuckDB.FilesTest do
  use ExUnit.Case, async: true

  alias SelectoDBDuckDB.{Adapter, Files}

  setup do
    {:ok, c} = Adapter.connect(database: ":memory:")

    base =
      Path.join(System.tmp_dir!(), "selecto_duckdb_files_#{System.unique_integer([:positive])}")

    root = Path.join(base, "root")
    outside = Path.join(base, "outside")
    File.mkdir_p!(root)
    File.mkdir_p!(outside)

    on_exit(fn ->
      Adapter.disconnect(c)
      File.rm_rf!(base)
    end)

    {:ok, _} =
      Adapter.execute(
        c,
        "CREATE TABLE sales (id INTEGER, region VARCHAR, amount DECIMAL(12,2), " <>
          "big DECIMAL(18,4), day DATE, note VARCHAR)",
        [],
        []
      )

    {:ok, _} =
      Adapter.execute(
        c,
        "INSERT INTO sales VALUES " <>
          "(1, 'east', 99999999.99, 99999999999999.9999, DATE '2026-12-07', 'it''s'), " <>
          "(2, 'west', -99999999.99, -99999999999999.9999, DATE '2026-01-31', NULL), " <>
          "(3, 'east', 0.00, 0.0000, NULL, 'x'), " <>
          "(4, 'west', NULL, NULL, NULL, NULL)",
        [],
        []
      )

    %{c: c, root: root, outside: outside}
  end

  defp rows!(c, sql, params \\ []) do
    assert {:ok, %{rows: rows}} = Adapter.execute(c, sql, params, [])
    rows
  end

  defp reason({:error, %Selecto.Error{type: :validation_error, details: %{reason: reason}}}),
    do: reason

  test "Parquet round trip keeps types and exact decimals", %{c: c, root: root} do
    assert {:ok, %{rows: 4, path: path}} =
             Files.copy_to(c, "SELECT * FROM sales ORDER BY id", [], "sales.parquet",
               root: root,
               compression: :zstd,
               row_group_size: 2
             )

    assert Path.basename(path) == "sales.parquet"
    assert {:ok, relation} = Files.read_parquet("sales.parquet", root: root)

    assert rows!(c, "SELECT * FROM " <> relation <> " ORDER BY id") ==
             rows!(c, "SELECT * FROM sales ORDER BY id")

    assert [[1, "east", amount, big, ~D[2026-12-07], "it's"] | _] =
             rows!(c, "SELECT * FROM " <> relation <> " ORDER BY id")

    assert amount == Decimal.new("99999999.99")
    assert big == Decimal.new("99999999999999.9999")

    assert rows!(
             c,
             "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM " <> relation <> ")"
           ) ==
             [
               ["id", "INTEGER"],
               ["region", "VARCHAR"],
               ["amount", "DECIMAL(12,2)"],
               ["big", "DECIMAL(18,4)"],
               ["day", "DATE"],
               ["note", "VARCHAR"]
             ]

    # Aggregates over the file are exact too.
    assert rows!(
             c,
             "SELECT region, sum(amount), max(big) FROM " <> relation <> " GROUP BY 1 ORDER BY 1"
           ) ==
             [
               ["east", Decimal.new("99999999.99"), Decimal.new("99999999999999.9999")],
               ["west", Decimal.new("-99999999.99"), Decimal.new("-99999999999999.9999")]
             ]
  end

  test "COPY binds the query's parameters and refuses to overwrite by default", %{
    c: c,
    root: root
  } do
    assert {:ok, %{rows: 2}} =
             Files.copy_to(
               c,
               "SELECT id, amount FROM sales WHERE region = $1",
               ["east"],
               "east.parquet",
               root: root
             )

    assert {:ok, relation} = Files.read_parquet("east.parquet", root: root, filename: true)

    assert [[1, amount, file], [3, zero, file]] =
             rows!(c, "SELECT * FROM " <> relation <> " ORDER BY id")

    assert amount == Decimal.new("99999999.99")
    assert Decimal.to_string(zero, :normal) == "0.00"
    assert Path.basename(file) == "east.parquet"

    assert :file_exists ==
             reason(Files.copy_to(c, "SELECT 1", [], "east.parquet", root: root))

    assert {:ok, %{rows: 1}} =
             Files.copy_to(c, "SELECT 1 AS id", [], "east.parquet", root: root, overwrite: true)

    assert {:ok, relation} = Files.read_parquet("east.parquet", root: root)
    assert rows!(c, "SELECT * FROM " <> relation) == [[1]]
  end

  test "CSV round trip with declared column types", %{c: c, root: root} do
    assert {:ok, %{rows: 4}} =
             Files.copy_to(c, "SELECT id, amount, note FROM sales ORDER BY id", [], "sales.csv",
               root: root,
               format: :csv,
               delimiter: "|"
             )

    assert {:ok, relation} =
             Files.read_csv("sales.csv",
               root: root,
               header: true,
               delim: "|",
               columns: [{"id", "INTEGER"}, {"amount", "DECIMAL(12,2)"}, {"note", "VARCHAR"}]
             )

    assert relation =~ "columns = {'id': 'INTEGER', 'amount': 'DECIMAL(12,2)', 'note': 'VARCHAR'}"

    assert rows!(c, "SELECT * FROM " <> relation <> " ORDER BY id") == [
             [1, Decimal.new("99999999.99"), "it's"],
             [2, Decimal.new("-99999999.99"), nil],
             [3, Decimal.new("0.00"), "x"],
             [4, nil, nil]
           ]
  end

  test "wildcards in the file name read each matching file inside the root", %{c: c, root: root} do
    for {name, id} <- [{"part-1.parquet", 1}, {"part-2.parquet", 2}] do
      assert {:ok, _} =
               Files.copy_to(c, "SELECT id, amount FROM sales WHERE id = $1", [id], name,
                 root: root
               )
    end

    assert {:ok, relation} = Files.read_parquet("part-*.parquet", root: root)
    assert relation =~ "read_parquet(['"

    assert rows!(c, "SELECT * FROM " <> relation <> " ORDER BY id") ==
             [[1, Decimal.new("99999999.99")], [2, Decimal.new("-99999999.99")]]

    assert :file_not_found == reason(Files.read_parquet("none-*.parquet", root: root))
    assert :invalid_path == reason(Files.read_parquet("*/part-1.parquet", root: root))
  end

  test "a quote in a file name is written and read safely", %{c: c, root: root} do
    assert {:ok, %{path: path}} =
             Files.copy_to(c, "SELECT 7 AS v", [], "it's.parquet", root: root)

    assert File.exists?(path)
    assert {:ok, relation} = Files.read_parquet("it's.parquet", root: root)
    assert rows!(c, "SELECT * FROM " <> relation) == [[7]]
  end

  test "paths outside the root are refused", %{c: c, root: root, outside: outside} do
    File.write!(Path.join(outside, "secret.csv"), "a\n1\n")
    File.ln_s!(Path.join(outside, "secret.csv"), Path.join(root, "link.csv"))
    File.ln_s!(outside, Path.join(root, "dir_link"))

    assert :path_outside_root == reason(Files.read_csv("../outside/secret.csv", root: root))

    assert :path_outside_root ==
             reason(Files.read_csv(Path.join(outside, "secret.csv"), root: root))

    assert :path_outside_root == reason(Files.read_csv("link.csv", root: root))
    assert :path_outside_root == reason(Files.read_csv("dir_link/secret.csv", root: root))
    assert :path_outside_root == reason(Files.read_csv("dir_link/*.csv", root: root))

    assert :path_outside_root ==
             reason(Files.copy_to(c, "SELECT 1", [], "../outside/x.parquet", root: root))

    assert :path_outside_root ==
             reason(Files.copy_to(c, "SELECT 1", [], "dir_link/x.parquet", root: root))

    refute File.exists?(Path.join(outside, "x.parquet"))
  end

  test "URLs, control characters, missing roots and unsafe targets are refused", %{
    c: c,
    root: root
  } do
    assert :invalid_path == reason(Files.read_parquet("s3://bucket/x.parquet", root: root))

    assert :invalid_path ==
             reason(Files.read_parquet("https://example.com/x.parquet", root: root))

    assert :invalid_path == reason(Files.read_parquet("x\n.parquet", root: root))
    assert :invalid_path == reason(Files.read_parquet("x{1,2}.parquet", root: root))
    assert :invalid_path == reason(Files.read_parquet("", root: root))
    assert :invalid_path == reason(Files.read_parquet(:x, root: root))
    assert :file_not_found == reason(Files.read_parquet("missing.parquet", root: root))
    assert :root_required == reason(Files.read_parquet("x.parquet"))
    assert :invalid_root == reason(Files.read_parquet("x.parquet", root: Path.join(root, "nope")))

    File.mkdir_p!(Path.join(root, "dir.parquet"))
    assert :invalid_path == reason(Files.copy_to(c, "SELECT 1", [], "dir.parquet", root: root))
    assert :invalid_path == reason(Files.copy_to(c, "SELECT 1", [], "a/b.parquet", root: root))
    assert :invalid_path == reason(Files.copy_to(c, "SELECT 1", [], "*.parquet", root: root))
  end

  test "options are an allowlist with validated values", %{c: c, root: root} do
    assert {:ok, _} = Files.copy_to(c, "SELECT 1 AS a", [], "ok.csv", root: root, format: :csv)

    assert :invalid_option == reason(Files.read_csv("ok.csv", root: root, nope: true))
    assert :invalid_option == reason(Files.read_csv("ok.csv", root: root, header: "yes"))
    assert :invalid_option == reason(Files.read_csv("ok.csv", root: root, delim: "||"))
    assert :invalid_option == reason(Files.read_csv("ok.csv", root: root, skip: -1))

    assert :invalid_option ==
             reason(
               Files.read_csv("ok.csv",
                 root: root,
                 columns: [{"a", "INTEGER'); DROP TABLE x; --"}]
               )
             )

    assert :invalid_option == reason(Files.read_csv("ok.csv", root: root, columns: [{"a", 1}]))
    assert :invalid_option == reason(Files.read_parquet("ok.csv", root: root, delim: ","))

    assert :invalid_option ==
             reason(Files.copy_to(c, "SELECT 1", [], "x.parquet", root: root, compression: :zip))

    assert :invalid_option ==
             reason(Files.copy_to(c, "SELECT 1", [], "x.parquet", root: root, row_group_size: 0))

    assert :invalid_option ==
             reason(Files.copy_to(c, "SELECT 1", [], "x.parquet", root: root, header: true))

    assert :invalid_option ==
             reason(Files.copy_to(c, "SELECT 1", [], "x.parquet", root: root, format: :json))

    assert :invalid_option ==
             reason(Files.copy_to(c, "SELECT 1", [], "x.parquet", root: root, overwrite: "yes"))
  end

  test "COPY exports a single read query only", %{c: c, root: root} do
    assert :invalid_query ==
             reason(Files.copy_to(c, "DELETE FROM sales", [], "x.parquet", root: root))

    assert :invalid_query ==
             reason(Files.copy_to(c, "SELECT 1; DROP TABLE sales", [], "x.parquet", root: root))

    assert :invalid_query == reason(Files.copy_to(c, 42, [], "x.parquet", root: root))
    assert rows!(c, "SELECT count(*) FROM sales") == [[4]]
    refute File.exists?(Path.join(root, "x.parquet"))
  end
end
