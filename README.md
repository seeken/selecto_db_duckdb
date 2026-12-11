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
- Streaming is not currently supported.
- Includes adapter callbacks for `execute_raw/3`, `validate_connection/1`,
  `connection_info/1`, and `transaction/3`.
- Implements portable flat writes, arbitrary `RETURNING`, atomic batches, and
  generated-key graphs. DuckDB `MERGE` is not advertised because Duckdbex's
  prepared path cannot bind its parameters safely; graphs use one ordered
  transaction instead.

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
only the low 32 bits of its unscaled integer. A read of such a value is wrong
whenever its unscaled integer is outside -2^31..2^31-1: a `DECIMAL(12,2)`
holding 99999999.99 reads as 14100654.07, and one holding 21474836.48 reads as
-21474836.48. This holds on every read path, including `min`/`max`, `CASE`,
`UNION`, lists and hand-written `RETURNING` passed to `execute/4`. `sum`
(a `DECIMAL(38,s)`) and widths 1 to 9 and 19 to 38 are exact. This adapter
does not repair reads. To read such values exactly, cast them in the query
(`CAST(col AS DECIMAL(38,s))` or `CAST(col AS VARCHAR)`), or declare the
columns with a width of 19 or more.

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
everything else in it, dates and intervals included, are returned as the
driver gives them. If the adapter cannot parse the column's type text, it
refuses any value holding a 3-tuple of DECIMAL shape, which also refuses a
DATE in October to December or an INTERVAL of 10 to 18 days.

A guarded write re-reads the written rows by their exact key. A graph child
binds its parent's exact returned key: values of columns whose type is a
DECIMAL of width 10 to 18 are bound as `Decimal`, and no other value is
converted. A returned DECIMAL of width 19 to 38 bound into a child field with
no declared type fails with `:execution_failed`; declare the field decimal. A
driver tuple of width 10 to 18 passed as the value of a field declared decimal
is still refused with `:invalid_value`, since the adapter cannot tell whether
it was truncated.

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

