"""Small helper functions shared across the sdc11073 library."""

from collections.abc import Callable, Iterable, Sequence


def apply_map[T, R](function: Callable[[T], R], iterable: Iterable[T]) -> Sequence[R]:
    """Call function for all elements of iterable.

    apply_map uses builtin map internally.
    """
    return list(map(function, iterable))
