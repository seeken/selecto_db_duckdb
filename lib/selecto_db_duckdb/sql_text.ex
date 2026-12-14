defmodule SelectoDBDuckDB.SQLText do
  @moduledoc false

  # A lexical look at one DuckDB statement: its leading keyword and its text
  # without a trailing `;`. Strings ('...', E'...'), quoted names ("..."),
  # dollar quotes ($tag$...$tag$), line comments and nested block comments
  # are skipped, so a `;` or keyword inside them is never seen.

  @read_keywords ~w(select with from values table pivot unpivot)

  @doc """
  `{:read, body}` for a query (its first token is SELECT, WITH, FROM,
  VALUES, TABLE, PIVOT, UNPIVOT or `(`), where `body` is the statement without a trailing
  `;` and the comments after it. `:other` for any other statement, for more
  than one statement, and for text that does not scan (an unterminated
  string, name or comment).

  A WITH may lead a DML statement; DuckDB's DESCRIBE tells the two apart.
  """
  def read_body(sql) when is_binary(sql) do
    with {:ok, keyword} <- leading_token(sql, 0),
         true <- keyword == "(" or keyword in @read_keywords,
         {:ok, body} <- single_statement(sql, 0) do
      {:read, body}
    else
      _ -> :other
    end
  end

  # The first token after whitespace and comments: a lower-cased word or "(".
  defp leading_token(sql, at) do
    case skip_blank(sql, at) do
      {:ok, at} ->
        case sql do
          <<_::binary-size(^at), "(", _::binary>> ->
            {:ok, "("}

          <<_::binary-size(^at), rest::binary>> ->
            case Regex.run(~r/\A[A-Za-z_]+/, rest) do
              [word] -> {:ok, String.downcase(word)}
              nil -> :error
            end
        end

      :error ->
        :error
    end
  end

  # Past whitespace and comments.
  defp skip_blank(sql, at) do
    case sql do
      <<_::binary-size(^at), c, _::binary>> when c in [?\s, ?\t, ?\n, ?\r, ?\f, ?\v] ->
        skip_blank(sql, at + 1)

      <<_::binary-size(^at), "--", _::binary>> ->
        skip_blank(sql, skip_line(sql, at + 2))

      <<_::binary-size(^at), "/*", _::binary>> ->
        case skip_block(sql, at + 2, 1) do
          {:ok, at} -> skip_blank(sql, at)
          :error -> :error
        end

      _ ->
        {:ok, at}
    end
  end

  # The text before the first top-level `;`, when nothing but blanks and
  # further `;` follow it; the whole text when there is no `;`.
  defp single_statement(sql, at) do
    case sql do
      <<_::binary-size(^at)>> ->
        {:ok, sql}

      <<body::binary-size(^at), ";", _::binary>> ->
        if only_blank_and_terminators?(sql, at + 1), do: {:ok, body}, else: :error

      _ ->
        case skip_token(sql, at) do
          {:ok, next} -> single_statement(sql, next)
          :error -> :error
        end
    end
  end

  defp only_blank_and_terminators?(sql, at) do
    case skip_blank(sql, at) do
      {:ok, at} when at == byte_size(sql) ->
        true

      {:ok, at} ->
        case sql do
          <<_::binary-size(^at), ";", _::binary>> -> only_blank_and_terminators?(sql, at + 1)
          _ -> false
        end

      :error ->
        false
    end
  end

  # Past one lexical unit starting at `at`.
  defp skip_token(sql, at) do
    case sql do
      <<_::binary-size(^at), "--", _::binary>> ->
        {:ok, skip_line(sql, at + 2)}

      <<_::binary-size(^at), "/*", _::binary>> ->
        skip_block(sql, at + 2, 1)

      <<_::binary-size(^at), e, ?', _::binary>> when e in [?e, ?E] ->
        if word_boundary?(sql, at), do: skip_quoted(sql, at + 2, ?', true), else: {:ok, at + 1}

      <<_::binary-size(^at), q, _::binary>> when q in [?', ?"] ->
        skip_quoted(sql, at + 1, q, false)

      <<_::binary-size(^at), ?$, _::binary>> ->
        skip_dollar(sql, at)

      <<_::binary-size(^at), _, _::binary>> ->
        {:ok, at + 1}
    end
  end

  # An E'...' prefix only when the E starts a token.
  defp word_boundary?(_sql, 0), do: true

  defp word_boundary?(sql, at) do
    previous = :binary.at(sql, at - 1)

    not (previous in ?a..?z or previous in ?A..?Z or previous in ?0..?9 or previous == ?_ or
           previous == ?$)
  end

  defp skip_line(sql, at) do
    case :binary.match(sql, "\n", scope: {at, byte_size(sql) - at}) do
      {position, 1} -> position + 1
      :nomatch -> byte_size(sql)
    end
  end

  defp skip_block(_sql, at, 0), do: {:ok, at}

  defp skip_block(sql, at, depth) do
    case sql do
      <<_::binary-size(^at), "*/", _::binary>> -> skip_block(sql, at + 2, depth - 1)
      <<_::binary-size(^at), "/*", _::binary>> -> skip_block(sql, at + 2, depth + 1)
      <<_::binary-size(^at), _, _::binary>> -> skip_block(sql, at + 1, depth)
      _ -> :error
    end
  end

  # A quoted string or name; the quote doubles inside it. In an E'...'
  # string a backslash escapes the next byte.
  defp skip_quoted(sql, at, quote, backslash?) do
    case sql do
      <<_::binary-size(^at), ?\\, _, _::binary>> when backslash? ->
        skip_quoted(sql, at + 2, quote, backslash?)

      <<_::binary-size(^at), ^quote, ^quote, _::binary>> ->
        skip_quoted(sql, at + 2, quote, backslash?)

      <<_::binary-size(^at), ^quote, _::binary>> ->
        {:ok, at + 1}

      <<_::binary-size(^at), _, _::binary>> ->
        skip_quoted(sql, at + 1, quote, backslash?)

      _ ->
        :error
    end
  end

  # `$tag$ ... $tag$` (tag empty or a name not starting with a digit). A `$`
  # followed by a digit is a parameter.
  defp skip_dollar(sql, at) do
    <<_::binary-size(^at), rest::binary>> = sql

    case Regex.run(~r/\A\$([A-Za-z_][A-Za-z0-9_]*)?\$/, rest) do
      [opener | _] ->
        if word_boundary?(sql, at) do
          from = at + byte_size(opener)

          case :binary.match(sql, opener, scope: {from, byte_size(sql) - from}) do
            {position, size} -> {:ok, position + size}
            :nomatch -> :error
          end
        else
          {:ok, at + 1}
        end

      nil ->
        {:ok, at + 1}
    end
  end
end
