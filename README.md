# SelectoDBDuckDB

DuckDB adapter package for the Selecto ecosystem.

This package provides `SelectoDBDuckDB.Adapter`, an external adapter module for
using Selecto against DuckDB via `duckdbex`.

## Installation

```elixir
def deps do
  [
    {:selecto, ">= 0.6.0 and < 0.7.0"},
    {:selecto_db_duckdb, "~> 0.5.0"}
  ]
end
```

Current package version: `0.5.0`.

## Usage

Pass the adapter explicitly when configuring Selecto:

```elixir
selecto =
  Selecto.configure!(domain, [database: ":memory:"],
    adapter: SelectoDBDuckDB.Adapter
  )
```

You can also connect manually and pass the live connection:

```elixir
{:ok, conn} = SelectoDBDuckDB.Adapter.connect(database: ":memory:")

selecto =
  Selecto.configure!(domain, conn,
    adapter: SelectoDBDuckDB.Adapter
  )
```

## Notes

- Placeholder style is `$N`.
- Decimal parameters use the public optional `parameter_placeholder/2` callback
  and retain their own exact scale, not the destination column's scale. A scalar
  `SELECT CAST($N AS DECIMAL(38,s))` preserves Duckdbex's prepared parameter
  metadata. Values stay separately bound; no decimal arithmetic context is used
  to derive precision. Queries and portable writes use the same hook.
- Parameters requiring more than 38 decimal digits are rejected before the
  driver. DuckDB's own 38-digit intermediate comparison limit still applies:
  combining a maximum-width whole value with a higher-scale operand can overflow
  a common decimal type. Exact transport does not promise arbitrary precision.
- Identifier quoting uses double quotes.
- Streaming is supported: `stream/4` (and so `Selecto.execute_stream/2`)
  reads a query's rows lazily, one DuckDB result chunk at a time (see
  "Streaming").
- Includes adapter callbacks for `execute_raw/3`, `validate_connection/1`,
  `connection_info/1`, and `transaction/3`.
- Implements portable flat writes, arbitrary `RETURNING`, atomic batches, and
  generated-key graphs. DuckDB `MERGE` is not advertised because Duckdbex's
  prepared path cannot bind its parameters safely; graphs use one ordered
  transaction instead.
- A `timeout:` cannot end a statement that DuckDB runs, as Duckdbex has no call for that. A
  read that takes longer returns `:timeout_error`, but only when its statement has finished.
  A statement of a write runs to its end, also the one that asks for the columns first.

## First query downloads DuckDB extensions

The DuckDB library that Duckdbex builds (DuckDB 1.4.4 with Duckdbex 0.3.21)
links no extensions statically. DuckDB installs and loads a known extension the
first time a statement needs one. Almost every statement needs
`core_functions`, including the adapter's own connection check
(`current_setting('default_collation')`). `CURRENT_DATE`, which Selecto's
database clock sample reads, and time zone work need `icu`. On a machine where
these are not cached, the first statements that need them download them from
`extensions.duckdb.org`: about 63 MB for the two, measured in a fresh container.
This needs network access and can take from several seconds to over a minute.
Without network access the statement fails with an "Extension Autoloading
Error".

DuckDB caches installed extensions in its extension directory, by default
`~/.duckdb/extensions/<duckdb version>/<platform>/`. Later runs load them from
there.

For an offline machine or a container image, install the extensions at build
time with the same Duckdbex (so the same DuckDB version and platform) that the
application uses, as the user that runs it:

```elixir
{:ok, db} = Duckdbex.open()
{:ok, conn} = Duckdbex.connection(db)
{:ok, _} = Duckdbex.query(conn, "INSTALL core_functions")
{:ok, _} = Duckdbex.query(conn, "INSTALL icu")
```

A different directory can be chosen with a `Duckdbex.Config` passed through the
adapter's `:config` option, for example
`config: %Duckdbex.Config{extension_directory: "/opt/duckdb/extensions"}`. Run
the `INSTALL` statements with the same directory. A DuckDB CLI or another
client does not help here: it may be a different DuckDB version, and most
builds link these extensions statically, so they install nothing.

## DECIMAL widths 10 to 18

Duckdbex 0.3.21, the DuckDB driver, returns a DECIMAL of width 10 to 18 with
only the low 32 bits of its unscaled integer: a `DECIMAL(12,2)` holding
99999999.99 comes back from the driver as 14100654.07, and one holding
21474836.48 as -21474836.48. Duckdbex 0.7 decodes these widths exactly but
also moves to DuckDB 2.0; this adapter repairs the values itself.

Reads return every DECIMAL exactly, as a `Decimal` with the column's scale
(`Decimal.new("0.0000")` for a `DECIMAL(10,4)` zero), at every width from 1
to 38. This covers every read through `execute/4`, `execute_raw/3`,
`stream/4` and Selecto: plain columns, aggregates (`sum`, `min`, `max`,
`arg_max`, `list`, `histogram`, ...), expressions, `CASE`, joins, CTEs,
subqueries, set operations, `PIVOT`, and DECIMALs inside LIST, ARRAY,
STRUCT, MAP and UNION values. Before a query runs, the adapter binds it with
`DESCRIBE`, which does not execute it, to learn each result column's type.
A query with no DECIMAL of width 10 to 18, date or timestamp then runs unchanged.
Otherwise it runs inside a projection that casts each such DECIMAL column to the
same type with those DECIMALs widened to width 38 and fails the query for an
infinite date or timestamp. The cast is exact, and the projection
keeps the query's column names and row order. Values are decoded by their
column's type, never by their shape. Dates and times are decoded in the same way:
a DATE is a `Date`, a TIME a `Time`, a TIMESTAMP (also `_S`, `_MS` and `_NS`) a
`NaiveDateTime` and a TIMESTAMPTZ a `DateTime` in UTC, all with microseconds. The
digits of a TIMESTAMP_NS beyond that are dropped, as in DuckDB's own cast to
TIMESTAMP. `TIME '24:00:00'`, which Elixir has no value for, fails the read. So does
an infinite date or timestamp (`detail: :infinite_time`): the driver ends the whole
Erlang VM for an infinite TIMESTAMP. HUGEINT and UHUGEINT values, such as the `sum`
of an integer column, are integers. INTERVAL
and TIMETZ values keep the driver's form. `avg` of a DECIMAL is a DOUBLE in
DuckDB and stays one.

Statements that are not queries run unchanged and keep the driver's values.
A hand-written `INSERT/UPDATE/DELETE ... RETURNING` passed to `execute/4` is
such a statement; write through `execute_write/3` to get exact RETURNING
values (below), and because an infinite TIMESTAMP that such a statement returns
still ends the VM. A query DuckDB cannot `DESCRIBE` but can still run is refused
with a `Selecto.Error` (`reason: :inexact_driver_decimal`) when its result
holds a value shaped like a DECIMAL of width 10 to 18. So is a column whose
type text the adapter cannot parse when it mentions such a DECIMAL.

Portable writes (`execute_write/3`, `execute_write_unsafe/3`) return these
widths exactly: inserts, updates, upserts, deletes, batches and graphs,
named `RETURNING` columns and `RETURNING *`. The adapter adds DuckDB's type
(`typeof`) of every returned column to the `RETURNING` clause, and DuckDB's
text of each column whose type mentions a DECIMAL of width 10 to 19. It
rebuilds each DECIMAL of width 10 to 18, alone or in a list, from that text and
checks it against the driver's value.

A returned STRUCT, MAP or UNION column whose type holds a DECIMAL of width 10
to 18 is walked by that type. If it holds a non-NULL such DECIMAL (of any
size), the write is refused with `:unsupported_returning` and rolled back;
leave the column out of `RETURNING` or widen the DECIMAL. NULL DECIMALs and
everything else in it are returned as a read returns them. If the adapter cannot parse the column's type text, it
refuses any value holding a 3-tuple of DECIMAL shape, which also refuses a
DATE in October to December or an INTERVAL of 10 to 18 days.

Returned values are those of a read. A write that would return an infinite date or
timestamp is refused with `:unsupported_returning` and undone; so is one that would
return a STRUCT, MAP or UNION that holds both a time and a text with the word
`infinity`. Leave the column out of `RETURNING`.

A guarded write re-reads the written rows by their exact key. A graph child
binds its parent's returned key as the write returned it. A
driver tuple of width 10 to 18 passed as the value of a field declared decimal
is still refused with `:invalid_value`, since the adapter cannot tell whether
it was truncated.

## Streaming

```elixir
{:ok, stream, columns} =
  SelectoDBDuckDB.Adapter.stream(conn, "SELECT id, amount FROM ledger WHERE id > $1", [0], [])

Enum.each(stream, fn [id, amount] -> ... end)
```

`stream/4` binds the query before it returns, so a query DuckDB cannot bind
fails then. Each enumeration runs the query and fetches its result with
`Duckdbex.fetch_chunk/1`, one DuckDB data chunk (up to 2,048 rows) at a
time, decoding DECIMALs exactly as `execute/4` does. The result is released
when the enumeration finishes, halts early or raises. A failure while
rows are read raises a `Selecto.Error` without the driver's message. Only
queries stream; other statements are refused with a validation error.
Duckdbex 0.3.21 materializes a statement's result inside DuckDB, so DuckDB
holds the whole result in native memory while the stream builds Elixir
terms one chunk at a time.

## Parquet and CSV files

`SelectoDBDuckDB.Files` builds `read_parquet(...)` and `read_csv(...)`
relations and runs `COPY (query) TO ... (FORMAT PARQUET | CSV)`. Each path is
confined to a `:root` directory: it is resolved against the root, with `..`
and every symbolic link followed, and refused unless it stays inside.
URLs, control characters and glob syntax other than `*` and `?` in the file
name are refused. Wildcards are expanded by the adapter, and each matching
file is checked. Options come from an allowlist, and their values are
validated and rendered by the adapter. `COPY` exports a single read query,
binds its parameters, and refuses to replace an existing file unless given
`overwrite: true`.

```elixir
alias SelectoDBDuckDB.Files

{:ok, %{rows: 1_000}} =
  Files.copy_to(conn, "SELECT * FROM sales WHERE year = $1", [2026], "sales.parquet",
    root: dir, compression: :zstd)

{:ok, relation} = Files.read_parquet("sales.parquet", root: dir)
SelectoDBDuckDB.Adapter.execute(conn, "SELECT sum(amount) FROM " <> relation, [], [])

{:ok, relation} =
  Files.read_csv("prices.csv", root: dir, header: true,
    columns: [{"sku", "VARCHAR"}, {"price", "DECIMAL(12,2)"}])
```

Refusals are `Selecto.Error` validation errors whose `details.reason` names
the cause (`:path_outside_root`, `:file_exists`, `:invalid_option`, ...).

## Analytical SQL

`SelectoDBDuckDB.Analytics` renders DuckDB's analytical clauses from
validated arguments, with names quoted by the adapter and numbers rendered by
it:

- `qualify_top_n/1` and `qualify/4`: `QUALIFY row_number() OVER (...) <= n`
  and other ranking or counting windows.
- `asof_join/3`: `ASOF [LEFT] JOIN ... ON <equalities> AND <inequality>`.
- `sample/3` and `tablesample/3`: `USING SAMPLE bernoulli(10 PERCENT)
  REPEATABLE (42)` and `TABLESAMPLE ...` (`:bernoulli`, `:system`, or
  `:reservoir` with `{n, :rows}`), validated by `SelectoDBDuckDB.Sampling`
  (below).
- `approx_quantile/2` and `histogram/1`.

```elixir
alias SelectoDBDuckDB.Analytics, as: A

"SELECT region, id, amount FROM sales " <>
  A.qualify_top_n(partition_by: ["region"], order_by: [{"amount", :desc}])

"SELECT t.id, q.price FROM trades AS t " <>
  A.asof_join("quotes", "q", by: [{{"t", "symbol"}, {"q", "symbol"}}],
    match: {{"t", "ts"}, :>=, {"q", "ts"}})
```

Their results go through the ordinary read path, so `histogram` keys and the
list form of `approx_quantile` over a DECIMAL come back as exact `Decimal`
values. A scalar `approx_quantile` of a DECIMAL is an approximate BIGINT in
DuckDB.

## Repeatable sampling and statistical provenance

`SelectoDBDuckDB.Sampling` validates canonical sampling options and renders
DuckDB's native `TABLESAMPLE` or `USING SAMPLE` clause:

```elixir
alias SelectoDBDuckDB.{Provenance, Sampling}

Sampling.tablesample(method: :bernoulli, percent: 10, seed: 42)
#=> "TABLESAMPLE bernoulli(10 PERCENT) REPEATABLE (42)"

Sampling.using_sample(%{"method" => "system", "percent" => 5, "seed" => 7})
#=> "USING SAMPLE system(5 PERCENT) REPEATABLE (7)"

"SELECT avg(v) FROM " <> Sampling.relation("readings", method: :reservoir, rows: 1_000, seed: 1)
```

The options are `:method` (`:bernoulli`, `:system` or `:reservoir`),
exactly one of `:percent` (0 to 100) and `:rows` (0 to 1,000,000,000,
reservoir only), and an optional `:seed` (an integer from 0 to 2,147,483,647,
the range DuckDB parses). `repeatable: true` requires a seed. Unknown keys,
string numbers, float seeds, out-of-range values and unknown methods are
refused with a `Selecto.Error` validation error (`details.reason` is
`:invalid_percent`, `:invalid_seed`, `:invalid_method`, ...) before any SQL
is built. `TABLESAMPLE` samples one table reference (or aliased subquery)
before joins and `WHERE`; `USING SAMPLE` samples the whole `FROM` clause.

Measured on DuckDB 1.4.4 with 600,000 to 3,000,000 rows, a seeded
`bernoulli` or `reservoir` sample drew the same rows on every run at 1, 4
and 8 threads. A seeded `system` sample drew different row groups from run
to run on more than one thread, and the same ones at `SET threads = 1`.
DuckDB documents seeds as repeatable only on a single thread, so
`Sampling.determinism/2` calls the first case `:observed` and only the
single-threaded one `:guaranteed`.

`SelectoDBDuckDB.Provenance.collect/4` measures one column and returns an
opt-in provenance envelope with `sample_size` (finite, non-NULL values),
`null_count`, `non_finite_count` with separate `nan`, `positive_infinity`
and `negative_infinity` counts, `estimator` (`:sample_n_minus_1` or
`:population_n`) with `degrees_of_freedom`, `sampling` (method, size,
seed, `repeatable`), `precision_mode`, `rounding_policy`,
`parallel_determinism`, the requested `statistics` and the statement that
ran. `Provenance.build/1` builds the same envelope from counts measured
elsewhere.

```elixir
{:ok, p} =
  Provenance.collect(conn, "readings", "value",
    sample: [method: :bernoulli, percent: 10, seed: 42],
    precision_mode: :ordered, order_by: ["id"],
    threads: 1, require_bit_reproducible: true)
```

In parallel, DuckDB adds DOUBLE partial sums in an order that changes from
run to run, so `sum`, `avg`, `var_samp` and `stddev_samp` can differ in
their last bits. Three opt-in guards make them bit-reproducible:

- `precision_mode: :ordered` with a total `order_by` uses ordered
  aggregates (`sum(x ORDER BY id)`). At any thread count the result equals
  a left-to-right IEEE 754 sum in that order.
- `precision_mode: :decimal` sums `CAST(x AS DECIMAL(38, s))` exactly and
  divides by `n` in `Decimal` (`:significant_digits`, default 34;
  `:rounding`, default `:half_even`). DOUBLE inputs are rounded half away
  from zero to `:decimal_scale` places (default 10). This mode offers sum
  and mean only.
- `threads: 1` runs the statement under `Provenance.with_threads/3`
  (`SET threads = 1`, restored afterwards). `threads` applies to the whole
  database instance, not only to one connection.

`require_bit_reproducible: true` refuses before running unless both the
aggregates and the sample are guaranteed to repeat.

## What DuckDB cannot do

These are refused as an unsupported feature, and `selecto_api` answers 501:

- a collection of related rows that has a limit, so also a query of `selecto_api` that selects
  the fields of a to-many association as a list (`["lines.name"]`). An association aggregate,
  such as the number of lines or their sum, works;
- a filter on related rows inside an outer join, which a many-to-many association needs in an
  aggregate. DuckDB has no outer join on a subquery. An inner join works;
- any other statement that DuckDB answers with `Not implemented Error`.

DuckDB refuses these too, but as a failed query (`selecto_api` answers 500):

- grouping by an expression that has a value of the query in it, such as an association
  aggregate with a tenant or a condition. The value has another placeholder in the `GROUP BY`
  than in the select list, so the two differ for DuckDB, as they do for PostgreSQL;
- ordering a grouped query by a field that is not grouped, as on most databases.

Writes that need the rows of a relationship locked or counted are refused with
`:write_capability_missing`, and `selecto_api` answers 422.

DuckDB checks a foreign key as soon as a row changes. An update of a key column of a row that
others refer to can fail with a `:foreign_key_violation`, though the reference stays valid.

## Governed writes

Applications write through `SelectoUpdato`, which validates every command,
batch, and graph against the domain's `writes` contract and hands this adapter
a single-use `Selecto.Write.Authorization` for exactly that payload.
`execute_write/3` refuses a write without one with `:ungoverned_write` before
any statement runs, leaving every row unchanged. `execute_write_unsafe/3` skips
that check; it exists for trusted tooling and this package's own tests, never
for application code.

## Local Workspace Development

Typed write assignments retain their declared cast inside a scalar SELECT so
Duckdbex can bind the expected parameter type even when the destination column
is wider (for example, an INTEGER declaration writing to BIGINT). The declared
type is not widened. Native tests cover insert/update/upsert, NULL values,
returned rows, cardinality rollback and rejection of INTEGER overflow.

For local multi-repo development against vendored ecosystem packages, set:

```bash
SELECTO_ECOSYSTEM_USE_LOCAL=true
```

When enabled, this package resolves `{:selecto, path: "../selecto"}`.

## CTE and VALUES names

Selecto holds one rule on every adapter. A name a query reads is a reference to
a CTE or VALUES list at two places only: a query's root, when its domain
declares no `source_schema` and the query defines a list of that name itself
(or, for a CTE body, one visible where the body sits), and an ad-hoc join
naming a visible list. Every other name is a table, and a table named like a
list defined anywhere in the statement refuses (`cte_name_collision`); one name
defined twice with different lists refuses (`cte_name_redefined`) unless the
two sit in different set members. A root named like one of its own lists reads
the list, even where a table of that name exists. A raw CTE's text must be
plain `name [(columns)] AS (...)` definitions; on DuckDB dollar quotes and
nested block comments in it are refused (`raw_cte_unparsed`). Names compare
case-insensitively.

