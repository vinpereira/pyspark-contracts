import functools
import types
from collections.abc import Callable
from typing import Any, Concatenate, Generic, ParamSpec, TypeVar, cast, overload

_S = TypeVar("_S")
_P = ParamSpec("_P")
_R = TypeVar("_R")


class callable_on_class(Generic[_S, _P, _R]):
    """Makes an instance method callable on the class too.

    ``MyContract.validate(df)`` runs as ``MyContract().validate(df)``: a ``Contract``
    keeps no state per instance, so a fresh one is equivalent. An explicit unbound call
    with an instance as first argument (``Contract.validate(self, df)``) is passed
    through unchanged. A class that can't be built without arguments (``ContractSchema``)
    gets a ``TypeError`` asking for an instance.
    """

    def __init__(self, func: Callable[Concatenate[_S, _P], _R]) -> None:
        self.__func__ = func
        functools.update_wrapper(cast(Any, self), func)

    @overload
    def __get__(self, obj: None, owner: type[_S]) -> Callable[_P, _R]: ...

    @overload
    def __get__(self, obj: _S, owner: type[_S] | None = None) -> Callable[_P, _R]: ...

    def __get__(self, obj: Any, owner: Any = None) -> Any:
        func = self.__func__
        if obj is not None:
            return types.MethodType(func, obj)

        @functools.wraps(func)
        def on_class(*args: Any, **kwargs: Any) -> Any:
            if args and isinstance(args[0], owner):
                return func(*args, **kwargs)
            return func(_instantiate(owner, func.__name__), *args, **kwargs)

        return on_class


def _instantiate(owner: type, name: str) -> Any:
    try:
        return owner()
    except TypeError as e:
        raise TypeError(
            f"{owner.__name__}.{name}() was called on the class, but {owner.__name__} needs "
            f"arguments to build an instance ({e}); call {name}() on an instance instead"
        ) from None
