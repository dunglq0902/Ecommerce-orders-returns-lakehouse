"""Public operational errors without connection strings or credentials."""


class LakehouseError(RuntimeError):
    """A violated pipeline invariant or an actionable operational failure."""


class ConflictError(LakehouseError):
    """An immutable object, batch, or active owner conflicts with this request."""


class QualityError(LakehouseError):
    """Business validation failed; publication is forbidden."""


class InjectedFailure(LakehouseError):
    """Explicit failure injection for recovery tests."""


def fail_at(actual: str, requested: str | None) -> None:
    if actual == requested:
        raise InjectedFailure(f"Injected failure at {actual}; retry with the same run ID")
