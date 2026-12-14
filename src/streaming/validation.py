"""
Validation as a Chain of Responsibility.

Each rule is a small class that checks one thing. Rules are linked into a
chain. For every row, the first rule that fails supplies the dead-letter
reason, and a rule that passes hands the row to the next rule. A row that
passes every rule gets a NULL reason, which means it is valid.

    chain = ValidationChain(
        NotNull("raw_value", reason="empty_payload"),
        WellFormedJson("e"),
        RequiredField("transaction_id"),
        ...
    )
    parsed.withColumn("error_reason", chain.error_reason())

Rules hold column *names* (or Columns) and only build expressions when the
chain is evaluated, so a chain can be created and inspected without Spark.
The chain is turned into one nested ``CASE WHEN`` column expression, so the
checks still run inside Spark's JVM in a single pass, not as a Python UDF.
Rule order matters: the earlier rule's reason wins, and a later rule may rely
on an earlier one having passed (a field check assumes the JSON parsed).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Iterator, Optional, Sequence

from pyspark.sql import Column
from pyspark.sql import functions as F

from src.streaming.schemas import CORRUPT_COL



def valid() -> Column:
    """The reason column for a row that passed every rule: NULL."""
    return F.lit(None).cast("string")


def _resolve(column: str | Column) -> Column:
    return F.col(column) if isinstance(column, str) else column


class ValidationRule(ABC):
    """One link in the chain: reports its own failure or defers to the next rule."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        self._next: Optional[ValidationRule] = None

    def then(self, rule: ValidationRule) -> ValidationRule:
        """Link ``rule`` after this one and return it, so links can be chained."""
        self._next = rule
        return rule

    @abstractmethod
    def failed(self) -> Column:
        """Boolean column: true where this rule rejects the row."""

    def error_reason(self) -> Column:
        """This rule's reason where it fails, otherwise whatever the rest of the chain says."""
        rest = self._next.error_reason() if self._next is not None else valid()
        return F.when(self.failed(), F.lit(self.reason)).otherwise(rest)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.reason!r})"


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------
class NotNull(ValidationRule):
    """The column must be present."""

    def __init__(self, column: str | Column, reason: str) -> None:
        super().__init__(reason)
        self.column = column

    def failed(self) -> Column:
        return _resolve(self.column).isNull()


class WellFormedJson(ValidationRule):
    """The struct parsed by ``from_json`` (PERMISSIVE) must exist and carry no corrupt record."""

    def __init__(self, struct: str = "e", reason: str = "malformed_json") -> None:
        super().__init__(reason)
        self.struct = struct

    def failed(self) -> Column:
        parsed = F.col(self.struct)
        return parsed.isNull() | parsed[CORRUPT_COL].isNotNull()


class RequiredField(NotNull):
    """A named field of the payload must be present: reason ``missing_field:<name>``."""

    def __init__(self, name: str, column: Optional[str | Column] = None, struct: str = "e") -> None:
        super().__init__(column if column is not None else f"{struct}.{name}", f"missing_field:{name}")


class Positive(ValidationRule):
    """A number must be greater than zero. A NULL passes: pair it with ``NotNull`` for that."""

    def __init__(self, column: str | Column, reason: str) -> None:
        super().__init__(reason)
        self.column = column

    def failed(self) -> Column:
        return _resolve(self.column) <= 0


class OneOf(ValidationRule):
    """The value must be one of ``allowed``. A NULL counts as not allowed."""

    def __init__(self, column: str | Column, allowed: Sequence[str], reason: str) -> None:
        super().__init__(reason)
        self.column = column
        self.allowed = tuple(allowed)

    def failed(self) -> Column:
        return ~F.coalesce(_resolve(self.column), F.lit("")).isin(*self.allowed)


# ---------------------------------------------------------------------------
# The chain
# ---------------------------------------------------------------------------
class ValidationChain:
    """
    Links rules in the order given and exposes the head of the chain.
    Linking sets each rule's successor, so give every chain its own rule instances.
    """

    def __init__(self, *rules: ValidationRule) -> None:
        if not rules:
            raise ValueError("a validation chain needs at least one rule")
        self.rules: tuple[ValidationRule, ...] = rules
        for current, following in zip(rules, rules[1:]):
            current.then(following)

    @property
    def reasons(self) -> list[str]:
        """Every reason this chain can produce, in priority order."""
        return [r.reason for r in self.rules]

    def error_reason(self) -> Column:
        """First failing rule's reason, or NULL when the row is valid."""
        return self.rules[0].error_reason()

    def __iter__(self) -> Iterator[ValidationRule]:
        return iter(self.rules)
