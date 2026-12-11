"""Lightweight pure-Python static SQL validator for synthesized dbt models.

No SQL parser dependency: SQL is emitted warehouse-native by ``SqlGenerator``, and DuckDB models
are additionally compiled and executed by dbt in Stage 3. This linter guards structure only:

1. ``SYNTAX_ERROR``: empty SQL after stripping dbt Jinja; unbalanced parentheses; a statement that
   does not start with ``SELECT`` / ``WITH``; malformed ``WITH name AS ( ... )`` CTE lists;
   ``SELECT`` with an empty projection or a dangling comma; ``FROM`` with no relation.
2. ``NO_SELECT_STAR``: ``SELECT *`` / ``SELECT alias.*`` in gold, platinum and mart models.
   ``COUNT(*)`` and other function-call stars are allowed.
"""

from __future__ import annotations

import re

from pydantic import BaseModel, Field

from de_agent.contracts.planner_schema import ModelLayer


class SqlLintViolation(BaseModel):
    model_name: str
    layer: str
    rule: str  # "SYNTAX_ERROR" or "NO_SELECT_STAR"
    message: str


class SqlLintReport(BaseModel):
    passed: bool
    target_dialect: str
    models_checked: int
    violations: list[SqlLintViolation] = Field(default_factory=list)


# Clause keywords that may not directly follow FROM (i.e. FROM is missing its relation).
_FROM_TERMINATORS = {
    "WHERE",
    "GROUP",
    "ORDER",
    "LIMIT",
    "HAVING",
    "QUALIFY",
    "WINDOW",
    "UNION",
    "EXCEPT",
    "INTERSECT",
    "SELECT",
    "FROM",
    "ON",
    "JOIN",
}
_SET_OPERATORS = {"UNION", "EXCEPT", "INTERSECT"}

_TOKEN_RE = re.compile(
    r"""
    "(?:[^"]|"")*"          # double-quoted identifier
  | `[^`]*`                 # backtick identifier (BigQuery)
  | \[[^\]]*\]              # bracket identifier
  | [A-Za-z_][A-Za-z0-9_$]* # keyword / identifier
  | \d+(?:\.\d+)?           # number
  | \S                      # any other single character
    """,
    re.VERBOSE,
)


class SqlLinter:
    """Static structural validator enforcing well-formed SELECT/WITH models and no SELECT * in gold/platinum."""

    SUPPORTED_DIALECTS = {"duckdb", "bigquery", "snowflake"}
    STRICT_LAYERS = {ModelLayer.GOLD.value, ModelLayer.PLATINUM.value, ModelLayer.MART.value}

    JINJA_CONFIG_PATTERN = re.compile(r"\{\{\s*config\(.*?\)\s*\}\}", re.DOTALL)
    JINJA_SOURCE_PATTERN = re.compile(
        r"\{\{\s*source\(\s*['\"]([a-zA-Z0-9_]+)['\"]\s*,\s*['\"]([a-zA-Z0-9_]+)['\"]\s*\)\s*\}\}"
    )
    JINJA_REF_PATTERN = re.compile(r"\{\{\s*ref\(\s*['\"]([a-zA-Z0-9_]+)['\"]\s*\)\s*\}\}")
    JINJA_BLOCK_PATTERN = re.compile(r"\{%-?.*?-?%\}", re.DOTALL)
    JINJA_COMMENT_PATTERN = re.compile(r"\{#.*?#\}", re.DOTALL)
    JINJA_EXPR_PATTERN = re.compile(r"\{\{.*?\}\}", re.DOTALL)

    def normalize_dialect(self, target_dialect: str) -> str:
        d = (target_dialect or "duckdb").strip().lower()
        return d if d in self.SUPPORTED_DIALECTS else "duckdb"

    def preprocess_dbt_jinja(self, sql: str) -> str:
        """Replaces dbt Jinja with plain-SQL placeholders: source() -> src.tbl, ref() -> __ref_name."""
        cleaned = self.JINJA_COMMENT_PATTERN.sub("", sql)
        cleaned = self.JINJA_CONFIG_PATTERN.sub("", cleaned)
        cleaned = self.JINJA_BLOCK_PATTERN.sub("", cleaned)
        cleaned = self.JINJA_SOURCE_PATTERN.sub(r"\1.\2", cleaned)
        cleaned = self.JINJA_REF_PATTERN.sub(r"__ref_\1", cleaned)
        cleaned = self.JINJA_EXPR_PATTERN.sub("__jinja_expr", cleaned)
        return cleaned.strip()

    # ------------------------------------------------------------------ lexing

    @staticmethod
    def _strip_literals_and_comments(sql: str) -> str:
        """Blanks string literals and removes SQL comments so their contents never affect structure."""
        out: list[str] = []
        i, n = 0, len(sql)
        while i < n:
            ch = sql[i]
            if ch == "-" and sql.startswith("--", i):
                end = sql.find("\n", i)
                i = n if end == -1 else end
            elif ch == "/" and sql.startswith("/*", i):
                end = sql.find("*/", i + 2)
                i = n if end == -1 else end + 2
                out.append(" ")
            elif ch == "'":
                j = i + 1
                while j < n:
                    if sql[j] == "'" and j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    if sql[j] == "\\" and j + 1 < n:
                        j += 2
                        continue
                    if sql[j] == "'":
                        break
                    j += 1
                out.append("''")
                i = j + 1
            else:
                out.append(ch)
                i += 1
        return "".join(out)

    @staticmethod
    def _tokenize(sql: str) -> list[str]:
        return _TOKEN_RE.findall(sql)

    # ------------------------------------------------------------------ structural checks

    @staticmethod
    def _matching_paren(tokens: list[str], open_idx: int) -> int:
        depth = 0
        for idx in range(open_idx, len(tokens)):
            if tokens[idx] == "(":
                depth += 1
            elif tokens[idx] == ")":
                depth -= 1
                if depth == 0:
                    return idx
        return -1

    def _check_parentheses(self, tokens: list[str]) -> str | None:
        depth = 0
        for tok in tokens:
            if tok == "(":
                depth += 1
            elif tok == ")":
                depth -= 1
                if depth < 0:
                    return "Unbalanced parentheses: ')' without a matching '('."
        if depth != 0:
            return f"Unbalanced parentheses: {depth} unclosed '('."
        return None

    def _check_statement_shape(self, tokens: list[str]) -> str | None:
        """Validates the leading SELECT, or a well-formed WITH name AS (...)[, ...] SELECT ... chain."""
        idx = 0
        while idx < len(tokens) and tokens[idx] == "(":
            idx += 1
        if idx >= len(tokens):
            return "Statement contains no SQL keywords."
        head = tokens[idx].upper()
        if head == "SELECT":
            return None
        if head != "WITH":
            return f"Statement must start with SELECT or WITH, found '{tokens[idx]}'."

        idx += 1
        if idx < len(tokens) and tokens[idx].upper() == "RECURSIVE":
            idx += 1
        while True:
            if idx >= len(tokens) or not re.match(r'^[A-Za-z_"`\[]', tokens[idx]):
                return "WITH clause must be followed by a CTE name."
            cte_name = tokens[idx]
            idx += 1
            if idx < len(tokens) and tokens[idx] == "(":  # optional column list
                close = self._matching_paren(tokens, idx)
                if close < 0:
                    return f"Unclosed column list for CTE '{cte_name}'."
                idx = close + 1
            if idx >= len(tokens) or tokens[idx].upper() != "AS":
                return f"CTE '{cte_name}' must be declared as '{cte_name} AS ( ... )'."
            idx += 1
            if idx < len(tokens) and tokens[idx].upper() == "NOT":
                idx += 1
            if idx < len(tokens) and tokens[idx].upper() == "MATERIALIZED":
                idx += 1
            if idx >= len(tokens) or tokens[idx] != "(":
                return f"CTE '{cte_name}' body must be wrapped in parentheses."
            close = self._matching_paren(tokens, idx)
            if close < 0:
                return f"Unclosed body for CTE '{cte_name}'."
            if close == idx + 1:
                return f"CTE '{cte_name}' has an empty body."
            idx = close + 1
            if idx < len(tokens) and tokens[idx] == ",":
                idx += 1
                continue
            break

        while idx < len(tokens) and tokens[idx] == "(":
            idx += 1
        if idx >= len(tokens) or tokens[idx].upper() != "SELECT":
            return "WITH clause must be followed by a main SELECT statement."
        return None

    def _select_projections(self, tokens: list[str]) -> tuple[list[tuple[int, list[list[str]]]], str | None]:
        """For every SELECT, returns its comma-split projection items; reports empty/dangling projections
        and FROM clauses without a relation."""
        results: list[tuple[int, list[list[str]]]] = []
        upper = [t.upper() for t in tokens]
        for idx, tok in enumerate(upper):
            if tok == "SELECT":
                depth = 0
                items: list[list[str]] = [[]]
                end = idx + 1
                while end < len(tokens):
                    t, u = tokens[end], upper[end]
                    if t == "(":
                        depth += 1
                    elif t == ")":
                        if depth == 0:
                            break
                        depth -= 1
                    elif depth == 0 and (u == "FROM" or u in _SET_OPERATORS or t == ";"):
                        break
                    if depth == 0 and t == ",":
                        items.append([])
                    else:
                        items[-1].append(t)
                    end += 1
                # DISTINCT / ALL qualifiers are not projections
                if items and items[0] and items[0][0].upper() in {"DISTINCT", "ALL"}:
                    items[0] = items[0][1:]
                if len(items) == 1 and not items[0]:
                    return results, "SELECT has an empty projection list."
                if any(not item for item in items):
                    return results, "SELECT projection list has an empty item (dangling comma)."
                results.append((idx, items))
            elif tok == "FROM":
                nxt = upper[idx + 1] if idx + 1 < len(upper) else None
                if nxt is None or nxt in _FROM_TERMINATORS or nxt in {")", ";", ","}:
                    return results, "FROM clause is missing a relation."
        return results, None

    @staticmethod
    def _is_star_projection(item: list[str]) -> bool:
        """`*`, `alias.*`, `"schema"."table".*` (optionally followed by EXCEPT/EXCLUDE/REPLACE modifiers)."""
        if not item:
            return False
        if item[0] == "*":
            return True
        # identifier ( . identifier )* . *
        i = 0
        while i + 1 < len(item) and item[i + 1] == ".":
            if i + 2 < len(item) and item[i + 2] == "*":
                return True
            i += 2
        return False

    # ------------------------------------------------------------------ public API

    def lint_model(
        self,
        model_name: str,
        sql: str,
        layer: str,
        target_dialect: str = "duckdb",
    ) -> list[SqlLintViolation]:
        layer_lower = (layer or "").strip().lower()

        def violation(rule: str, message: str) -> SqlLintViolation:
            return SqlLintViolation(model_name=model_name, layer=layer_lower, rule=rule, message=message)

        cleaned = self.preprocess_dbt_jinja(sql)
        tokens = self._tokenize(self._strip_literals_and_comments(cleaned))
        # A trailing statement terminator is fine.
        while tokens and tokens[-1] == ";":
            tokens.pop()
        if not tokens:
            return [violation("SYNTAX_ERROR", f"Model '{model_name}' SQL is empty after stripping Jinja blocks.")]

        dialect = self.normalize_dialect(target_dialect)
        for check in (self._check_parentheses, self._check_statement_shape):
            problem = check(tokens)
            if problem:
                return [violation("SYNTAX_ERROR", f"Syntax error ({dialect}) in '{model_name}': {problem}")]

        projections, problem = self._select_projections(tokens)
        if problem:
            return [violation("SYNTAX_ERROR", f"Syntax error ({dialect}) in '{model_name}': {problem}")]

        violations: list[SqlLintViolation] = []
        if layer_lower in self.STRICT_LAYERS and any(
            self._is_star_projection(item) for _, items in projections for item in items
        ):
            violations.append(
                violation(
                    "NO_SELECT_STAR",
                    f"Wildcard 'SELECT *' is prohibited in {layer_lower} model '{model_name}'. "
                    f"Explicitly project contract columns.",
                )
            )
        return violations

    def lint_models(
        self,
        model_sql_map: dict[str, str],
        model_layer_map: dict[str, str],
        target_dialect: str = "duckdb",
    ) -> SqlLintReport:
        dialect = self.normalize_dialect(target_dialect)
        all_violations: list[SqlLintViolation] = []
        for model_name, sql in model_sql_map.items():
            all_violations.extend(
                self.lint_model(
                    model_name=model_name,
                    sql=sql,
                    layer=model_layer_map.get(model_name, "staging"),
                    target_dialect=dialect,
                )
            )
        return SqlLintReport(
            passed=len(all_violations) == 0,
            target_dialect=dialect,
            models_checked=len(model_sql_map),
            violations=all_violations,
        )
