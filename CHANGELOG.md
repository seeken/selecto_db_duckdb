# Changelog

All notable changes to `selecto_db_duckdb` will be documented in this file.

## Unreleased

- Added: writes to a domain whose tables state `required_filters` of their own check that a new
  reference names no hidden row (the `:hidden` checks of `metadata.reference_conditions`).
- Breaking: a write that a constraint of the database refuses fails with
  `:native_constraint_violation`, with its `category` and, for NOT NULL, its `column`, as with
  the other adapters, so an API can answer 422. Before, it was `:execution_failed`.
- Fixed: two rows of one statement with the same key are a `:unique_violation`, and the values
  in the message no longer count. Before, a value could change the category.
- Changed: a statement that DuckDB does not implement, such as an outer join on a subquery, is
  an unsupported feature, so an API can answer 501. Before, it was a failed query.
- Security: an upsert that writes the tenant column, or has it in its conflict target, changes the
  row that it finds only if that row has the same tenant already, compared byte by byte.
  Otherwise it is a `:cardinality_mismatch`. The adapter
  reports this as `stored_tenants`. Needs the matching `selecto`.
- Security: the check of a reference after a write finds the written row by its primary key and
  compares text byte by byte. Before, a row that differs only in the case of its tenant could
  stand in for it.
- Security: for a host with several tenants, or without a limit, an insert, update or upsert
  checks that a referenced row has the tenant of the row that refers to it. Needs the matching
  `selecto`.
- Security: tenants are compared exactly. Under `COLLATE NOCASE`, `NOACCENT` or such a
  `default_collation`, tenants `a` and `A` could read, change and delete each other's rows.
  Store and bind one spelling of a tenant id. Needs the matching `selecto`.
- Breaking: an update that only the guard of a reference keeps from its rows is a
  `:cardinality_mismatch`, whatever count was expected. Before, it was a success with no rows
  if none was expected. Needs the matching `selecto`.
- Fixed: a call on a closed connection answers a `Selecto.Error` of the type
  `:connection_error`. Before, it raised the driver's `ArgumentError`.
- Breaking: a write or transaction that a fatal, internal or I/O error of DuckDB stops at
  `COMMIT` fails with `:transaction_outcome_unknown`, since it may have reached the log.
  Before, it was `:transaction_failed`. A conflict or a constraint at `COMMIT` is a refusal
  as before.
- Security, breaking: a child written through its parent has to meet the `where` and the `conditions` of that association, as it is stored and as the write leaves it. Otherwise the write is refused with `:cardinality_mismatch`. Before, a closed line could be stored, changed or deleted through an association of the open ones, and an owned set deleted the closed lines that it did not list. Needs the matching `selecto`. A new or changed row is read again in the same transaction. DuckDB takes no lock, so another transaction can still change the parent at the same time.
- Security, breaking: a write is refused with `:cardinality_mismatch` when the row that it leaves meets the conditions of none of the associations that take its key to different tables, such as a note of type `"vendor"` below a customer. Before, it was stored. The rows are read again in the same transaction. DuckDB takes no lock, so another transaction can still delete the customer or vendor at the same time. Needs the matching `selecto`.
- Breaking: a write whose value is not one of its field's type is refused with
  `:invalid_value` and the field's name, before any statement. Before, `Decimal.new("1.5")`
  was stored as `2` in an integer column, `Decimal.new("3")` as `true`, `1` as a UUID and
  a `DateTime` as a date or time; any other such value failed with `:execution_failed`.
- Results change: a map, list or other value of a JSON column is stored as JSON, and text
  as a JSON string. Before, maps, lists and plain text failed, and text that reads as JSON
  was stored as that JSON.
- Fixed: a `Time` can be written and compared. Before, the driver refused it.
- Fixed: text that is not valid UTF-8, in a parameter or in a list, ended the whole Erlang
  VM inside the driver. It is refused now, a write with `:invalid_value`.
- Security, breaking: a primary key that the database makes is checked, in the same transaction, against the tables that share it. Before, a new profile could get the `id` of another tenant's user. It is refused with `:cardinality_mismatch`. DuckDB takes no lock, so two concurrent transactions can still each write a row of one key.
- Fixed: a result with an infinite TIMESTAMP ended the whole Erlang VM inside the
  driver, and an infinite DATE or TIMESTAMP_NS came back as a finite one. Reads and
  streams now fail with `reason: :unreadable_driver_value`, `detail: :infinite_time`,
  and a portable write that would return such a value is refused with
  `:unsupported_returning` and undone. A statement written by hand, such as
  `INSERT ... RETURNING` through `execute/4`, is not checked.
- Breaking: a 128-bit integer (HUGEINT, UHUGEINT), such as the `sum` of an integer
  column, is an integer. Before, it was the driver's `{upper, lower}`: `{0, 3}` for 3.
- Breaking: the rows that a portable write returns hold a DECIMAL as a `Decimal`, as
  reads do. Before: `{250, 9, 2}`. After: `Decimal.new("2.50")`. A graph child takes
  a returned DECIMAL of any width in a field without a declared type; widths 19 to
  38 failed before.
- Added: `string_agg`, with a delimiter, an order and `distinct`. Before, the adapter
  refused it with "Adapter does not support the requested SQL fragment".
- Breaking: dates and times come back as Elixir values, as from the other adapters,
  in reads, streams and the rows that a portable write returns, also inside lists,
  structs, maps and unions. Before: `{2026, 12, 7}` and
  `{{2026, 12, 7}, {10, 11, 12, 500}}`. After: `~D[2026-12-07]` and
  `~N[2026-12-07 10:11:12.000500]`; a TIMESTAMPTZ is a `DateTime` in UTC. The
  fraction of the driver's tuple was in the unit of the column's type, so half a
  second read as `500` from a TIMESTAMP_MS. `TIME '24:00:00'` fails the read, as on
  PostgreSQL. A returned date that a write graph binds to a text column is stored as
  its ISO text; the write failed before.
- Security: a foreign key guard with `presence: :optional` refuses a key that names
  another tenant's row and takes one that names none, for rows that share the key of
  the row they refer to. Before, such a guard was unknown.
- Breaking: a time assigned to a column declared `storage: :naive_utc` is stored in
  UTC. Before, a session outside UTC stored its local time, whatever form the
  value had. Rows that such a session wrote are still wrong: find them by writer
  and date, and repair them once with
  `UPDATE t SET col = (col AT TIME ZONE '<session zone>') AT TIME ZONE 'UTC' WHERE ...`.
  See `docs/read_clocks.md` of selecto.
- Epoch columns take dates and times in writes, which failed before.
- Security: the tenant guard of a reference takes a list of tenants, so that a write
  under a limit such as `{"tenant_id", {:in, [7, 8]}}` cannot refer to another
  tenant's row. Needs the `selecto` release that sends the list.
- The lock file takes `decimal` 3.2.1, which fixes
  [EEF-CVE-2026-137152](https://osv.dev/vulnerability/EEF-CVE-2026-137152): a long
  text could stall the parser. A host's own lock file decides for the host, so
  update `decimal` there too.
- Breaking: updates and deletes compare dates and times as reads do, so they choose the rows that
  a read of the same filter shows: values without an offset in the zone of the
  enforced query, else the host's or the session's, and epoch columns with fractions
  of a second. See the changelog of selecto, and review deletes. Text such as
  `2026-01-12T00:00`, `2026-01-12 00:00:00 UTC` and `2026-01-12T24:00:00`, which
  DuckDB's own cast read, is refused in these filters, as in reads.
- Results change outside UTC: a `utc_datetime` literal or cast in a computed value
  is a `TIMESTAMPTZ`, so it names the same instant in every session. A column
  that the domain does not declare as `storage: :naive_utc` but that is a
  `TIMESTAMP` is read as UTC in expressions.
- Support `date_trunc` (`Selecto.Expr.date_trunc/2`) and JSON path existence
  (`Selecto.Expr.json_path_exists/2`). A number in the path names an array element
  or an object key, whichever the value there has. A wildcard or a negative index
  in the path is refused, as on the other databases. A named time zone and the other
  JSON operations are refused.
- A cast of a literal to another type, such as
  `Selecto.Expr.cast({:literal, "00701"}, :integer)` or of `7` to `:string`,
  runs. DuckDB refused the query, because it evaluated the cast before the value
  was bound.
- Fix reads of DECIMAL widths 10 to 18, which Duckdbex 0.3.21 silently
  truncated to the low 32 bits of their unscaled integer on every read path
  (a `DECIMAL(12,2)` holding 99999999.99 read as 14100654.07). Each query is
  bound with `DESCRIBE` first, and one returning such a DECIMAL (at any depth
  of LIST, ARRAY, STRUCT, MAP or UNION) runs inside an exact widening
  projection. Reads now return every DECIMAL, at every width, as an exact
  `Decimal` with the column's scale, decided by the column's type.
  **Breaking:** reads used to return the driver's `{unscaled, width, scale}`
  tuples. Statements other than queries (including hand-written DML
  `RETURNING`) are unchanged; portable writes keep returning their exact
  driver-shaped tuples.
- Add streaming: `stream/4` (used by `Selecto.execute_stream/2`) reads a
  query lazily over Duckdbex result chunks, with exact DECIMALs;
  `supports?(:stream)` is now true.
- Add `SelectoDBDuckDB.Files`: governed `read_parquet`, `read_csv` and
  `COPY ... TO` (Parquet or CSV) confined to a root directory, with
  allowlisted options.
- Add `SelectoDBDuckDB.Analytics`: `QUALIFY`, `ASOF JOIN`,
  `USING SAMPLE ... REPEATABLE`, `approx_quantile` and `histogram`
  fragments.
- Add `SelectoDBDuckDB.Sampling`: canonical, strictly validated sampling
  options (`bernoulli` / `system` / `reservoir`, percent or rows, seed)
  rendered as DuckDB's `TABLESAMPLE` or `USING SAMPLE ... REPEATABLE (seed)`,
  plus `Analytics.tablesample/3`. Seeds are now limited to DuckDB's
  0..2,147,483,647: `Analytics.sample/3` used to render larger seeds, which
  DuckDB refused with a parser error.
- Add `SelectoDBDuckDB.Provenance`: an opt-in statistical provenance
  envelope (sample size, NULL / NaN / ±Infinity counts, estimator,
  sampling, precision mode, rounding policy, parallel determinism). It
  also adds bit-reproducible aggregate guards: ordered aggregates, DECIMAL
  accumulation and a `SET threads` guard.

- Return DECIMAL values of width 10 to 18 exactly from portable writes
  (inserts, updates, upserts, deletes, batches and graphs, including
  `RETURNING *`). Duckdbex 0.3.21 keeps only the low 32 bits of such a value,
  so earlier versions returned a wrong value whenever its unscaled integer was
  outside -2^31..2^31-1. Two writes depended on those values:
  - A guarded write whose key is such a DECIMAL re-read the written row by the
    truncated key. It refused an in-scope write when no row had the truncated
    key, and accepted a write that moved its row out of the trusted scope when
    another in-scope row had it. Guarded writes now re-read by the exact key.
  - A graph child bound its parent's truncated key: a child field with no
    declared type stored the wrong key, and a field declared decimal was
    refused with `invalid_value`. A sync node's cleanup deleted the child row
    the graph had just written and kept the stale row holding the truncated
    key. Children now bind the exact key, and cleanup keeps the written row.

  A returned STRUCT, MAP or UNION column is checked by its type: one that
  holds a non-NULL DECIMAL of width 10 to 18 is refused with
  `unsupported_returning` and the write rolled back; NULL DECIMALs, dates and
  intervals in it are returned. Reads are exact too (above).

- Preserve exact decimal values in inserts, updates, upserts, batches and nested
  writes, including foreign-key guards. Earlier versions rounded decimal
  assignments to three places before writing them to the column, and could
  reject large values that the column could hold. Values now reach the column
  without that rounding; its declared scale controls any final rounding.
  Decimal parameters outside DuckDB's supported precision return a typed error.

- Normalize declared decimal/numeric inputs (`:decimal`, `"decimal"`, `:numeric`,
  `"numeric"`) before binding: integers are exact, floats
  use `Decimal.from_float/1` (shortest round-trip digits), and trimmed text must
  be a complete plain decimal literal, optionally signed or exponentiated.
  Assignment and foreign-key guards use the same exact decimal. Decimal text
  longer than 1,000 bytes after trimming ASCII whitespace (tab, newline,
  vertical tab, form feed, carriage return, space) is refused with
  `invalid_value`; the trim is a linear byte walk and the limit is checked
  before the text is parsed. A zero whose exponent is positive or below -38
  (for example `"0e100000"`) is written as plain zero, as smaller exponents
  already were.
  Underscore text such as `1_000`, previously accepted by DuckDB, is now refused. NULL
  remains accepted, subject to database constraints and existing foreign-key
  guards. Driver decimal tuples of widths 1–9 and 19–38 normalize exactly.
  Widths 10–18 passed as values return `invalid_value` because the driver
  truncates them; pass the value itself or declare the key with at least 19
  digits. Returned parent keys of widths 10–18 bound into graph children are
  exact (see above). Malformed decimal tuples,
  booleans, other nonnumeric values, nonfinite numbers and unsupported precision
  return `invalid_value` before execution.

- Under a foreign-key guard, a Decimal value is now compared exactly for a
  field of any declared type or none, according to the parent key column's
  own type (the guard branches on `typeof` of the key, which DuckDB folds to
  one branch):
  - a VARCHAR key is compared as text with DuckDB's text of the Decimal,
    which has no trailing fractional zeros, no exponent and no `+` sign
    (Decimal `1.50` compares as `'1.5'`, `1E+2` as `'100'`). That is also the text a string or text field
    stores, so string fields compare text with text, as they did before, and
    the stored text always equals a parent key. Keys spelled any other way
    (`'1.50'`, `'+2'`, `'1E+2'`, `' 1.5'`) are refused for Decimal values,
    whatever the field type. A Decimal that needs all 38 decimal places has
    no leading zero in that text (`1E-38` compares as `'.000…01'`).
    Non-numeric keys elsewhere in a VARCHAR parent column no longer fail the
    statement.
  - a DOUBLE or FLOAT key matches only a Decimal that is exactly a double,
    compared as that double; any other Decimal (for example `0.1` or
    `1.0000000000000001`) is refused with `cardinality_mismatch`.
  - any other key type keeps the exact DECIMAL comparison. DuckDB's 38-digit
    limit (see README) still fails the statement when a parent key cannot be
    widened to the Decimal's scale. An ENUM or JSON key is not VARCHAR to
    `typeof`, so it takes this branch too: DuckDB casts each key to the
    Decimal's scale, which can round it (key `'1.5'` matches Decimal `2`),
    and a key that is not a number fails the statement. A BOOLEAN key
    matches Decimal `1` or `0`. Use a VARCHAR or numeric key for exact
    Decimal comparison.
  The guard repeats the bound Decimal once per branch, which adds about
  0.1 to 0.35 ms to a guarded Decimal write against a non-text key; a text
  key is no longer cast row by row and is much faster on large tables.
  A guarded Decimal that a declared non-decimal type cannot hold exactly is
  refused with `invalid_value`, including fractional or out-of-range
  integers, inexact DOUBLE values, and BOOLEAN values other than 0 or 1.
  NULL under a guard on a field with no DuckDB type mapping (untyped, or a
  type such as `:json`) now reports `cardinality_mismatch` where it
  used to report `execution_failed`.
  Values needing more than 38 decimal places (for example the float 1.5e-38
  or text `"1e-39"` on a decimal/numeric field) are now refused with
  `invalid_value` where 0 used to be stored.
  Limits: the guard proves a parent key equal to the Decimal; what is stored
  is the assignment cast to the child column. A field with no declared type
  cannot be held to "stored equals compared", because the compiler does not
  know the child column's type: an untyped field over an INTEGER column given
  Decimal `1.5` matches parent `1.5` and stores `2`. Likewise a field declared
  decimal/numeric over a column that is not DECIMAL stores that column's cast
  of the value. Declare the field type that matches the column to get the
  exactness checks above.

- Normalize public read refusals to `%Selecto.Error{code, type, details}` and
  support opaque rollback reasons from the core transaction boundary. Native
  call sites use the core 0.6 `configure!/3` constructor; lazy read failures
  raise `Selecto.Error` directly where streams are supported.

- Governed computed values: the canonical casts and `days_between`
  (`date_diff('day', ...)` of the two dates). JSON text extraction stays
  unsupported.
- A raw CTE's text must be plain definitions, comments allowed; every name it
  defines counts (several in one text, comments before them, backtick or
  double-quoted names), and text that does not parse refuses `raw_cte_unparsed`.
  A plain CTE or VALUES list name (letters, digits, underscores, not reserved)
  is written unquoted in its definition and every root and join naming it, so a
  mixed-case list root reads its list and host SQL naming it unquoted reads it
  too. Raw text may be iodata with `{:param, value}` markers; text this adapter
  would lex differently refuses `raw_cte_unparsed` (see the README). A query
  member the read does not use no longer makes every read refuse
  `tenant_scope_missing`.
- Only a query's root reads a CTE or VALUES list of its name, and only when its
  domain declares no `source_schema`; joined schemas, through tables and
  declared tables stay tables (`cte_name_collision`). A root named like one of
  its own lists reads the list, even where a table of that name exists. CASE
  subqueries count like filter subqueries; a raw CTE no longer raises `BadMapError`. An embedded query missing its
  required tenant refuses `tenant_scope_missing` instead of raising.
- Tested against Selecto's single CTE and VALUES name rule: a filter subquery
  or a declared non-association join reads its table, and an outer list of that
  name refuses (`cte_name_collision`); a domain rooted on a CTE reads the CTE;
  lists of one name in two union members are private to each.
- TW-09 post-image: a guarded INSERT/UPDATE/UPSERT (`metadata.post_image`)
  returns its rows' keys and re-reads them under the scope in the same
  transaction; a row outside it rolls back with `query_rule_violation`. The
  relation resolves as DuckDB resolves the write (temp, then the current
  database and schema; a view is refused) and the key must be a primary key
  or a unique constraint over NOT NULL columns, else
  `query_rule_not_evaluable`.

- Fixed: `column_catalog/2` reports every column of a table nondeterministic
  when its regenerated CREATE statement declares any `COLLATE` (DuckDB's
  catalog views do not show per-column collations), so `VARCHAR COLLATE
  NOCASE` never decides `<>` in process. Table names match case-insensitively
  and may be schema-qualified.

- `column_catalog/2`: information_schema data types (with precision and
  scale) for SelectoUpdato's verified candidate check (query_enforced_scalar
  v2); a session `default_collation` marks every column nondeterministic.

- `execute_write/3` refuses a write without the `Selecto.Write.Authorization`
  the governed entry point (`SelectoUpdato`) issued for exactly that command,
  batch or graph, with `:ungoverned_write` and no row changed. The raw
  implementation moved to `execute_write_unsafe/3`, for trusted tooling and
  adapter tests only.

## [0.5.0] - 2026-08-14

### Changed
- Normalize the custom O'Saasy Hex metadata to `LicenseRef-O-Saasy`; the
  packaged license text and licensing terms are unchanged.
- Raised the Selecto baseline to `0.5.0` and implemented the explicit runtime
  and normalized result/error/type ports.
- Unsupported dialect fragments now return structured capability evidence
  instead of inheriting PostgreSQL fallback SQL.
- Added an explicit DuckDB dialect for portable datetime formatting and
  case-insensitive comparisons, with fail-closed timezone/epoch conversion.

## [0.2.0] - 2026-08-12

### Added
- Added versioned portable insert, update, upsert, and delete compilation with
  bound values, governed predicates, foreign-key guards, and `RETURNING`.
- Added atomic batch and generated-key graph execution with complete rollback
  and logical cardinality enforcement.
- Added in-memory runtime coverage for tenant/reference isolation, upsert,
  generated keys, and rollback.

### Changed
- Reports native `MERGE` as unavailable for portable execution because the
  current Duckdbex prepared path cannot bind MERGE parameters safely; ordered
  transactional graph execution is used instead.

## [0.1.0] - Unreleased

### Changed
- Updated installation guidance to reflect the direct `selecto` dependency
  path for the adapter contract.
