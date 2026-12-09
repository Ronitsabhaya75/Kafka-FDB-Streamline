"""Input checks for the serialize functions.

Each raises `InputTypeError` or `InputValueError` with the offending `field`. Nothing
is coerced. Messages about `bytes` and `str` inputs give their Python type, never
their content.
"""

from collections.abc import Iterable, Iterator
from typing import Any

from fdb_kafka_bridge.serialization.errors import InputTypeError, InputValueError
from fdb_kafka_bridge.serialization.model import (
    _MAX_BRIDGE_TIMESTAMP_NS,
    _MAX_SEQUENCE_NO,
    _MAX_TOTAL_MUTATIONS,
    _MAX_TYPE_CODE,
    _MAX_VERSION,
    FDBDirectoryContext,
    MutationType,
    NativeMutation,
)


def at(index: int | None, *, label: str = "position") -> str:
    """`" at <label> <index>"` for an error message, or `""` when index is absent."""
    return "" if index is None else f" at {label} {index}"


def _rendered(value: int) -> str:
    # CPython raises a bare ValueError when asked to print an int past ~4300 digits.
    # That would replace the InputValueError being built.
    if value.bit_length() > 128:
        return f"an int of {value.bit_length()} bits"
    return str(value)


def _integer(
    value: int,
    *,
    field: str,
    maximum: int | None,
    minimum: int = 0,
    index: int | None = None,
) -> None:
    # Exact type. `isinstance` would let bool, IntEnum and numpy scalars through.
    if type(value) is not int:
        raise InputTypeError(
            f"{field}{at(index)} must be int, got {type(value).__name__}",
            field=field,
            index=index,
        )
    if value < minimum or (maximum is not None and value > maximum):
        domain = f">= {minimum}" if maximum is None else f"in {minimum}..{maximum}"
        raise InputValueError(
            f"{field}{at(index)} must be {domain}, got {_rendered(value)}",
            field=field,
            index=index,
        )


def fdb_version(value: int) -> None:
    """Require `0.._MAX_VERSION`."""
    _integer(value, field="fdb_version", maximum=_MAX_VERSION)


def sequence_no(value: int, *, field: str = "sequence_no") -> None:
    """Require `0.._MAX_SEQUENCE_NO`. `field` is the keyword name to report."""
    _integer(value, field=field, maximum=_MAX_SEQUENCE_NO)


def assigned_sequence_no(value: int, *, index: int) -> None:
    """Require a position assigned inside a batch to fit `0.._MAX_SEQUENCE_NO`."""
    _integer(value, field="sequence_no", maximum=_MAX_SEQUENCE_NO, index=index)


def total_mutations(value: int) -> None:
    """Require `0.._MAX_TOTAL_MUTATIONS`."""
    _integer(value, field="total_mutations", maximum=_MAX_TOTAL_MUTATIONS)


def max_record_bytes(value: int) -> None:
    """Require a budget of at least 1. There is no upper bound."""
    _integer(value, field="max_record_bytes", maximum=None, minimum=1)


def _text(
    value: Any,
    field: str,
    *,
    allow_empty: bool = False,
    index: int | None = None,
) -> None:
    """Require a str that encodes as UTF-8.

    Args:
        value: The value to check.
        field: Parameter or attribute name to report.
        allow_empty: Whether an empty string is permissible.
        index: Position in mutations, or None outside a batch.

    Raises:
        InputTypeError: If value is not a str.
        InputValueError: If value is empty (when not allow_empty) or not
            UTF-8 encodable.
    """
    if not isinstance(value, str):
        raise InputTypeError(
            f"{field}{at(index)} must be str, got {type(value).__name__}",
            field=field,
            index=index,
        )
    if not allow_empty and not value:
        raise InputValueError(
            f"{field}{at(index)} must not be empty",
            field=field,
            index=index,
        )
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise InputValueError(
            f"{field}{at(index)} (str of length {len(value)}) is not UTF-8-encodable",
            field=field,
            index=index,
        ) from None


def stream_name(value: str) -> None:
    """Require a non-empty `str` that encodes as UTF-8."""
    _text(value, "stream_name")


def bridge_timestamp_ns(value: int) -> None:
    """Require `0.._MAX_BRIDGE_TIMESTAMP_NS`."""
    _integer(value, field="bridge_timestamp_ns", maximum=_MAX_BRIDGE_TIMESTAMP_NS)


def envelope(name: str, timestamp_ns: int) -> None:
    """Check `stream_name`, then `bridge_timestamp_ns`."""
    stream_name(name)
    bridge_timestamp_ns(timestamp_ns)


def mutations(value: Iterable[NativeMutation]) -> Iterator[NativeMutation]:
    """Require an iterable and return its iterator, unread."""
    # Guard `iter()` only. A TypeError raised mid-iteration is the caller's
    # generator failing.
    try:
        return iter(value)
    except TypeError as error:
        raise InputTypeError(
            f"mutations must be iterable, got {type(value).__name__}", field="mutations"
        ) from error


def param(value: bytes, *, field: str, index: int | None = None) -> None:
    """Require `bytes` for `param1` or `param2`."""
    # Runs before protobuf sees the value. Protobuf swallows a `None` kwarg and
    # would write a record with an empty key.
    if not isinstance(value, bytes):
        raise InputTypeError(
            f"{field}{at(index)} must be bytes, got {type(value).__name__}",
            field=field,
            index=index,
        )


def type_code(value: int, *, index: int | None = None) -> int:
    """Require an `int` in 0..255 that is not a `bool`. Returns it as a plain `int`."""
    # Reject `bool` here. Older protobuf runtimes accept `True` as 1, which would
    # be a silent CLEAR_RANGE.
    if not isinstance(value, int) or isinstance(value, bool):
        raise InputTypeError(
            f"type{at(index)} must be int, got {type(value).__name__}",
            field="type",
            index=index,
        )
    code = int(value)
    if not 0 <= code <= _MAX_TYPE_CODE:
        raise InputValueError(
            f"type{at(index)} must be in 0..{_MAX_TYPE_CODE}, got {_rendered(code)}",
            field="type",
            index=index,
        )
    return code


def _attribute(mutation: NativeMutation, field: str, index: int | None) -> Any:
    try:
        return getattr(mutation, field)
    except AttributeError as error:
        raise InputTypeError(
            f"{type(mutation).__name__}{at(index)} is not a native mutation: "
            f"no {field!r} attribute",
            field=field,
            index=index,
        ) from error


def native(
    mutation: NativeMutation, *, index: int | None = None
) -> tuple[int, bytes, bytes]:
    """Require a native mutation. Returns its checked `(type, param1, param2)`."""
    # Read each attribute once, by name, in this order. The reads are the
    # conformance check.
    code = type_code(_attribute(mutation, "type", index), index=index)
    param1 = _attribute(mutation, "param1", index)
    param(param1, field="param1", index=index)
    param2 = _attribute(mutation, "param2", index)
    param(param2, field="param2", index=index)
    return code, param1, param2


def natives(
    value: Iterable[NativeMutation], *, first_sequence_no: int = 0
) -> list[tuple[int, bytes, bytes]]:
    """Require every mutation, and the position each is assigned, to be valid."""
    checked: list[tuple[int, bytes, bytes]] = []
    for index, mutation in enumerate(mutations(value)):
        # Check before the read. Past 2**32 mutations protobuf would raise its own
        # ValueError, and only once the whole group is in memory.
        assigned_sequence_no(first_sequence_no + index, index=index)
        checked.append(native(mutation, index=index))
    return checked


def is_range_within_subspace(begin_key: bytes, end_key: bytes, prefix: bytes) -> bool:
    """Check whether [begin_key, end_key) is contained within subspace prefix."""
    if begin_key >= end_key:
        return False
    if begin_key < prefix:
        return False
    stripped = prefix.rstrip(b"\xff")
    if not stripped:
        return False
    prefix_bound = stripped[:-1] + bytes([stripped[-1] + 1])
    return end_key <= prefix_bound


def stream_id(value: int | None) -> None:
    """Require None or uint64 in 0..2**64 - 1."""
    if value is not None:
        _integer(value, field="stream_id", maximum=2**64 - 1)


def source_id(value: str | None) -> None:
    """Require None or non-empty UTF-8 str."""
    if value is not None:
        _text(value, "source_id")


def directory_context(value: Any, *, index: int | None = None) -> None:
    """Require None or valid FDBDirectoryContext."""
    if value is not None:
        if not isinstance(value, FDBDirectoryContext):
            got = type(value).__name__
            raise InputTypeError(
                f"directory{at(index)} must be FDBDirectoryContext, got {got}",
                field="directory",
                index=index,
            )
        if not isinstance(value.subspace_prefix, bytes):
            got = type(value.subspace_prefix).__name__
            raise InputTypeError(
                f"directory.subspace_prefix{at(index)} must be bytes, got {got}",
                field="directory.subspace_prefix",
                index=index,
            )
        if not value.subspace_prefix:
            raise InputValueError(
                f"directory.subspace_prefix{at(index)} must not be empty",
                field="directory.subspace_prefix",
                index=index,
            )
        if not value.subspace_prefix.rstrip(b"\xff"):
            raise InputValueError(
                f"directory.subspace_prefix{at(index)} must not be all \\xff bytes",
                field="directory.subspace_prefix",
                index=index,
            )
        if not isinstance(value.path, tuple):
            got = type(value.path).__name__
            raise InputTypeError(
                f"directory.path{at(index)} must be tuple, got {got}",
                field="directory.path",
                index=index,
            )
        if not value.path:
            raise InputValueError(
                f"directory.path{at(index)} must not be empty",
                field="directory.path",
                index=index,
            )
        for i, elem in enumerate(value.path):
            if not isinstance(elem, str):
                got = type(elem).__name__
                raise InputTypeError(
                    f"directory.path[{i}]{at(index)} must be str, got {got}",
                    field="directory.path",
                    index=index,
                )
            if not elem:
                raise InputValueError(
                    f"directory.path[{i}]{at(index)} must not be empty",
                    field="directory.path",
                    index=index,
                )
            try:
                elem.encode("utf-8")
            except UnicodeEncodeError:
                raise InputValueError(
                    f"directory.path[{i}]{at(index)} (length {len(elem)}) is not "
                    "UTF-8-encodable",
                    field="directory.path",
                    index=index,
                ) from None


def identity_pair(
    stream_id: int | None,
    source_id: str | None,
) -> None:
    """Require stream_id and source_id to both be present or both be None."""
    if (stream_id is None) != (source_id is None):
        field = "source_id" if source_id is None else "stream_id"
        raise InputValueError(
            "stream_id and source_id must both be present or both be None",
            field=field,
        )


def check_mutation_within_directory(
    code: int,
    param1: bytes,
    param2: bytes,
    directory: FDBDirectoryContext,
    *,
    field: str = "mutation",
    index: int | None = None,
    fdb_version: int | None = None,
) -> None:
    """Verify that a mutation key or clear range falls within directory prefix."""
    if code == MutationType.CLEAR_RANGE:
        if not is_range_within_subspace(param1, param2, directory.subspace_prefix):
            suffix = (
                f" at version {fdb_version}, sequence {index}"
                if fdb_version is not None
                else at(index, label="position")
            )
            raise InputValueError(
                f"Clear range falls outside directory subspace prefix{suffix}",
                field=field,
                index=index,
            )
    else:
        if not param1.startswith(directory.subspace_prefix):
            suffix = (
                f" at version {fdb_version}, sequence {index}"
                if fdb_version is not None
                else at(index, label="position")
            )
            raise InputValueError(
                f"Mutation key does not start with directory subspace prefix{suffix}",
                field=field,
                index=index,
            )
