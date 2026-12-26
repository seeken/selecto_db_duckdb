defmodule SelectoDBDuckDB.SharedKeyReferenceTest do
  @moduledoc """
  A profile has the key of its user. Such a key names no other tenant's user, but
  the user may be missing, as either row can be the first.

  User 1 is tenant 7's, user 2 tenant 8's and user 3 tenant 9's.
  """
  use ExUnit.Case, async: true

  alias Selecto.Tenant
  alias SelectoDBDuckDB.Adapter

  @writes [:insert, :multi]

  setup do
    {:ok, db} = Adapter.connect(database: ":memory:")

    for statement <- [
          "CREATE TABLE users (id INTEGER PRIMARY KEY, tenant_id INTEGER)",
          "CREATE TABLE teams (id INTEGER PRIMARY KEY, tenant_id INTEGER)",
          "CREATE TABLE profiles (id INTEGER PRIMARY KEY, tenant_id INTEGER, team_id INTEGER, " <>
            "bio VARCHAR(20), UNIQUE (tenant_id, id))",
          "INSERT INTO users VALUES (1, 7), (2, 8), (3, 9)",
          "CREATE TABLE tenant_users (id INTEGER, tenant_id INTEGER, PRIMARY KEY (tenant_id, id))",
          "INSERT INTO tenant_users VALUES (5, 8)"
        ],
        do: sql(db, statement)

    %{db: db}
  end

  @seven {"tenant_id", 7}

  test "a profile takes the key of its own tenant's user or of none", %{db: db} do
    bind = &Selecto.with_tenant(&1, %{tenant_id: 7, tenant_field: "tenant_id"})

    for {limit, engine, allowed} <- [
          {:none, & &1, [1, 5]},
          {:bound, bind, [1, 5]},
          {:host_filter, &Tenant.host_filter(&1, @seven), [1, 5]},
          {:required, &Tenant.require_tenant_filter(&1, @seven), [1, 5]},
          {:several, &Tenant.host_filter(&1, {"tenant_id", {:in, [7, 9]}}), [1, 5]}
        ],
        write <- @writes,
        limit == :bound or write != :upsert,
        id <- [1, 2, 3, 5] do
      sql(db, "DELETE FROM profiles")
      profile = %{"id" => id, "tenant_id" => 7, "bio" => "new"}
      engine = profiles() |> Selecto.configure!(db, adapter: Adapter) |> engine.()

      result =
        case write(write, profile, engine) do
          {:ok, _result} -> :ok
          {:error, error} -> error.type
          {:error, _step, error, _changes} -> error.type
        end

      expected = if id in allowed, do: :ok, else: :cardinality_mismatch
      assert {limit, write, id, result} == {limit, write, id, expected}

      stored = if expected == :ok, do: [[id]], else: []
      assert {limit, write, id, sql(db, "SELECT id FROM profiles")} == {limit, write, id, stored}
    end
  end

  # Tenant 8 has a user 5, and tenant 7 may have one too.
  test "a pair of tenant columns gives each tenant its own rows of the key", %{db: db} do
    pair = %{source_scope_key: :tenant_id, target_scope_key: :tenant_id}
    profile = %{"id" => 5, "tenant_id" => 7, "bio" => "new"}

    for {authored, expected} <- [{pair, :ok}, {%{}, :error}] do
      domain =
        profiles()
        |> put_in([:schemas, :users, :source_table], "tenant_users")
        |> update_in([:source, :associations, :user], &Map.merge(&1, authored))

      engine = domain |> Selecto.configure!(db, adapter: Adapter) |> Selecto.with_tenant(7)
      assert {authored, elem(write(:insert, profile, engine, domain), 0)} == {authored, expected}
      sql(db, "DELETE FROM profiles")
    end
  end

  # Without a tenant, a user of the same key may be another tenant's.
  test "a table with the same key says whose its rows are", %{db: db} do
    silent = update_in(profiles(), [:schemas, :users], &Map.delete(&1, :tenant_field))
    owned = put_in(silent, [:source, :associations, :user, :ownership], :owned)
    relationship = &%{user: %{ownership: &1, cardinality: :one}}

    shared =
      put_in(silent, [:writes, :constraints], %{
        foreign_keys: %{
          id: %{
            source: :input,
            references: %{relation: "users", field: "id", tenant_field: false}
          }
        }
      })

    for {domain, expected} <- [
          {silent, :invalid_domain},
          {put_in(silent, [:writes, :relationships], relationship.(:shared_reference)),
           :invalid_domain},
          {owned, :ok},
          {put_in(silent, [:writes, :relationships], relationship.(:owned)), :ok},
          {shared, :ok}
        ],
        limit <- [
          & &1,
          &Selecto.with_tenant(&1, 7),
          &Tenant.host_filter(&1, {"tenant_id", {:in, [7, 8]}})
        ] do
      sql(db, "DELETE FROM profiles")
      engine = domain |> Selecto.configure!(db, adapter: Adapter) |> limit.()
      profile = %{"id" => 2, "tenant_id" => 7, "bio" => "new"}

      case write(:insert, profile, engine, domain) do
        {:ok, _result} ->
          assert expected == :ok

        {:error, error} ->
          assert error.type == expected, inspect(error)
          assert error.message =~ ~s("ownership": "owned")
          assert error.message =~ ~s("tenant_field": false)
      end
    end
  end

  defp write(write, profile, engine, domain \\ profiles())

  defp write(:insert, profile, engine, domain) do
    domain
    |> SelectoUpdato.new()
    |> SelectoUpdato.insert(profile)
    |> SelectoUpdato.execute(engine)
  end

  defp write(:multi, profile, engine, _domain) do
    SelectoUpdato.multi()
    |> SelectoUpdato.multi_insert(:profile, profiles(), profile)
    |> SelectoUpdato.run(engine)
  end

  defp sql(db, statement) do
    {:ok, result} = Adapter.execute(db, statement, [], [])
    result.rows
  end

  defp profiles do
    user = %{
      queryable: :users,
      field: :user,
      owner_key: :id,
      related_key: :id,
      cardinality: :one
    }

    "profiles"
    |> domain(tenant_id: :integer, bio: :string)
    |> Map.put(:schemas, %{users: source("users", id: :integer, tenant_id: :integer)})
    |> put_in([:source, :associations], %{user: user})
  end

  defp domain(table, columns) do
    columns = [{:id, :integer} | columns]

    %{
      name: table,
      source: source(table, columns),
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          insert: %{enabled: true},
          update: %{enabled: true},
          upsert: %{enabled: true, conflict_targets: [[:tenant_id, :id]]}
        },
        fields:
          Map.new(columns, fn {name, _type} ->
            {name, %{insertable: true, updatable: name != :id}}
          end)
      }
    }
  end

  defp source(table, columns) do
    %{
      source_table: table,
      primary_key: :id,
      tenant_field: :tenant_id,
      fields: Keyword.keys(columns),
      redact_fields: [],
      columns: Map.new(columns, fn {name, type} -> {name, %{type: type}} end),
      associations: %{}
    }
  end
end
