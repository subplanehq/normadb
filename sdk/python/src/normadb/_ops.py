"""One definition per API call, driven blocking or asynchronously.

Every call of the SDK is written once, as a generator that yields
:class:`~normadb._http.Request` (or :class:`Sleep`) steps, receives each
decoded :class:`~normadb._http.Response` back and returns the parsed result.
The generator never touches the network; a driver does:

* :func:`run` sends each step with the blocking transport,
* :func:`arun` awaits the asynchronous transport,

and both retry through the same :mod:`normadb._http` core. A surface (a read
view, a database, a namespace) is generic in its mode, one of the marker
classes :class:`Sync`, :class:`Async`, :class:`SyncRaw` and
:class:`AsyncRaw`. The :class:`Endpoint` descriptor turns a generator method
into ``Callable[P, T]``, ``Callable[P, Awaitable[T]]`` or their
:class:`~normadb._http.RawResponse` forms according to that mode, for type
checkers and at run time alike, so the blocking and the asynchronous clients
can never drift apart.
"""

from __future__ import annotations

import asyncio
import copy
import functools
import time
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Concatenate,
    Generator,
    Generic,
    Iterator,
    Optional,
    ParamSpec,
    Sequence,
    TypeVar,
    cast,
    Union,
    overload,
)

from ._http import Config, RawResponse, Request, Response, asend, raw, send
from .errors import NormaError

if TYPE_CHECKING:
    from typing_extensions import Self

__all__ = [
    "Sync",
    "Async",
    "SyncRaw",
    "AsyncRaw",
    "Surface",
    "Sleep",
    "Op",
    "Pages",
    "fetch",
    "endpoint",
    "handle",
    "paged",
]

P = ParamSpec("P")
T = TypeVar("T")
R = TypeVar("R")
Pg = TypeVar("Pg")
M = TypeVar("M")


class Sync:
    """Mode marker: calls block and return their result."""


class Async:
    """Mode marker: calls return awaitables; pagers are async iterators."""


class SyncRaw:
    """Mode marker of ``with_raw_response`` on a blocking surface."""


class AsyncRaw:
    """Mode marker of ``with_raw_response`` on an asynchronous surface."""


RAW_OF: dict[type, type] = {Sync: SyncRaw, Async: AsyncRaw}


@dataclass(frozen=True)
class Runtime:
    """The configuration and transport of one client."""

    cfg: Config
    transport: Any


@dataclass(frozen=True)
class Sleep:
    """A step that waits (batch polling)."""

    seconds: float


Step = Union[Request, Sleep]
Op = Generator[Step, Optional[Response], T]


class Surface(Generic[M]):
    """A handle whose calls are driven in mode ``M``."""

    def __init__(self, rt: Runtime, mode: type[M]) -> None:
        self._rt = rt
        self._mode = mode

    def _in_mode(self, mode: type[Any]) -> Any:
        clone = copy.copy(self)
        clone._mode = mode
        return clone

    def _raw(self) -> Any:
        return self._in_mode(RAW_OF.get(self._mode, self._mode))

    def _plain(self) -> type[Any]:
        return Async if self._mode in (Async, AsyncRaw) else Sync


def fetch(req: Request) -> Op[Response]:
    """Yields ``req`` and returns its response (``yield from fetch(req)``)."""
    resp = yield req
    if resp is None:
        raise NormaError("the driver sent no response for a request step")
    return resp


def run(rt: Runtime, op: Op[T]) -> tuple[T, Optional[Response]]:
    """Drives ``op`` with the blocking transport; returns the result and the
    last response."""
    last: Optional[Response] = None
    reply: Optional[Response] = None
    error: Optional[NormaError] = None
    while True:
        try:
            step = op.throw(error) if error is not None else op.send(reply)
        except StopIteration as stop:
            return stop.value, last
        reply, error = None, None
        if isinstance(step, Sleep):
            time.sleep(step.seconds)
            continue
        try:
            last = reply = send(rt.cfg, rt.transport, step)
        except NormaError as e:
            error = e


async def arun(rt: Runtime, op: Op[T]) -> tuple[T, Optional[Response]]:
    """Drives ``op`` with the asynchronous transport."""
    last: Optional[Response] = None
    reply: Optional[Response] = None
    error: Optional[NormaError] = None
    while True:
        try:
            step = op.throw(error) if error is not None else op.send(reply)
        except StopIteration as stop:
            return stop.value, last
        reply, error = None, None
        if isinstance(step, Sleep):
            await asyncio.sleep(step.seconds)
            continue
        try:
            last = reply = await asend(rt.cfg, rt.transport, step)
        except NormaError as e:
            error = e


def call(surface: Surface[Any], op: Op[T]) -> Any:
    """Drives ``op`` in the surface's plain mode: the result, or an awaitable."""
    if surface._plain() is Sync:
        return run(surface._rt, op)[0]

    async def go() -> T:
        return (await arun(surface._rt, op))[0]

    return go()


class Endpoint(Generic[P, T]):
    """A call defined once as a generator method; see the module docstring."""

    def __init__(self, fn: Callable[Concatenate[Any, P], Op[T]]) -> None:
        self._fn = fn
        functools.update_wrapper(cast(Any, self), fn)

    def op(self, obj: Any, *args: P.args, **kwargs: P.kwargs) -> Op[T]:
        """The undriven generator of this call on ``obj``, to compose calls."""
        return self._fn(obj, *args, **kwargs)

    @overload
    def __get__(self, obj: None, owner: Any) -> Self: ...
    @overload
    def __get__(self, obj: Surface[Sync], owner: Any) -> Callable[P, T]: ...
    @overload
    def __get__(self, obj: Surface[Async], owner: Any) -> Callable[P, Awaitable[T]]: ...
    @overload
    def __get__(self, obj: Surface[SyncRaw], owner: Any) -> Callable[P, RawResponse[T]]: ...
    @overload
    def __get__(self, obj: Surface[AsyncRaw], owner: Any) -> Callable[P, Awaitable[RawResponse[T]]]: ...
    def __get__(self, obj: Any, owner: Any = None) -> Any:
        if obj is None:
            return self
        fn, rt, mode = self._fn, obj._rt, obj._mode
        if mode is Sync:

            def blocking(*a: Any, **kw: Any) -> Any:
                return run(rt, fn(obj, *a, **kw))[0]

            return functools.wraps(fn)(blocking)
        if mode is SyncRaw:

            def blocking_raw(*a: Any, **kw: Any) -> Any:
                return raw(*run(rt, fn(obj, *a, **kw)))

            return functools.wraps(fn)(blocking_raw)
        if mode is Async:

            async def awaiting(*a: Any, **kw: Any) -> Any:
                return (await arun(rt, fn(obj, *a, **kw)))[0]

            return functools.wraps(fn)(awaiting)

        async def awaiting_raw(*a: Any, **kw: Any) -> Any:
            return raw(*(await arun(rt, fn(obj, *a, **kw))))

        return functools.wraps(fn)(awaiting_raw)


class Handle(Generic[P, T]):
    """A call that returns a new handle rather than response data (for
    example ``db.snapshot()``); it has no raw form."""

    def __init__(self, fn: Callable[Concatenate[Any, P], Op[T]]) -> None:
        self._fn = fn
        functools.update_wrapper(cast(Any, self), fn)

    @overload
    def __get__(self, obj: None, owner: Any) -> Self: ...
    @overload
    def __get__(self, obj: Surface[Sync], owner: Any) -> Callable[P, T]: ...
    @overload
    def __get__(self, obj: Surface[Async], owner: Any) -> Callable[P, Awaitable[T]]: ...
    def __get__(self, obj: Any, owner: Any = None) -> Any:
        if obj is None:
            return self
        fn = self._fn

        def bound(*a: Any, **kw: Any) -> Any:
            return call(obj, fn(obj, *a, **kw))

        return functools.wraps(fn)(bound)


@dataclass(frozen=True)
class Pages(Generic[Pg, R]):
    """A pure description of a paged read: the first request, how to parse a
    page, its rows, and the request of the next page (``None`` at the end)."""

    first: Request
    parse: Callable[[Response], Pg]
    rows: Callable[[Pg], Sequence[R]]
    next: Callable[[Request, Pg], Optional[Request]]


def _pages(rt: Runtime, spec: Pages[Pg, R]) -> Iterator[R]:
    req: Optional[Request] = spec.first
    while req is not None:
        page = spec.parse(send(rt.cfg, rt.transport, req))
        yield from spec.rows(page)
        req = spec.next(req, page)


async def _apages(rt: Runtime, spec: Pages[Pg, R]) -> AsyncIterator[R]:
    req: Optional[Request] = spec.first
    while req is not None:
        page = spec.parse(await asend(rt.cfg, rt.transport, req))
        for row in spec.rows(page):
            yield row
        req = spec.next(req, page)


class Paged(Generic[P, Pg, R]):
    """A lazy auto-paging read: an iterator (async iterator) of rows that
    follows the cursor until the server returns none. Its raw form returns
    the first page."""

    def __init__(self, fn: Callable[Concatenate[Any, P], Pages[Pg, R]]) -> None:
        self._fn = fn
        functools.update_wrapper(cast(Any, self), fn)

    @overload
    def __get__(self, obj: None, owner: Any) -> Self: ...
    @overload
    def __get__(self, obj: Surface[Sync], owner: Any) -> Callable[P, Iterator[R]]: ...
    @overload
    def __get__(self, obj: Surface[Async], owner: Any) -> Callable[P, AsyncIterator[R]]: ...
    @overload
    def __get__(self, obj: Surface[SyncRaw], owner: Any) -> Callable[P, RawResponse[Pg]]: ...
    @overload
    def __get__(self, obj: Surface[AsyncRaw], owner: Any) -> Callable[P, Awaitable[RawResponse[Pg]]]: ...
    def __get__(self, obj: Any, owner: Any = None) -> Any:
        if obj is None:
            return self
        fn, rt, mode = self._fn, obj._rt, obj._mode
        if mode is Sync:

            def rows(*a: Any, **kw: Any) -> Any:
                return _pages(rt, fn(obj, *a, **kw))

            return functools.wraps(fn)(rows)
        if mode is Async:

            def arows(*a: Any, **kw: Any) -> Any:
                return _apages(rt, fn(obj, *a, **kw))

            return functools.wraps(fn)(arows)
        if mode is SyncRaw:

            def first(*a: Any, **kw: Any) -> Any:
                spec = fn(obj, *a, **kw)
                resp = send(rt.cfg, rt.transport, spec.first)
                return raw(spec.parse(resp), resp)

            return functools.wraps(fn)(first)

        async def afirst(*a: Any, **kw: Any) -> Any:
            spec = fn(obj, *a, **kw)
            resp = await asend(rt.cfg, rt.transport, spec.first)
            return raw(spec.parse(resp), resp)

        return functools.wraps(fn)(afirst)


def endpoint(fn: Callable[Concatenate[Any, P], Op[T]]) -> Endpoint[P, T]:
    """Decorates a generator method as an :class:`Endpoint`."""
    return Endpoint(fn)


def handle(fn: Callable[Concatenate[Any, P], Op[T]]) -> Handle[P, T]:
    """Decorates a generator method as a :class:`Handle`."""
    return Handle(fn)


def paged(fn: Callable[Concatenate[Any, P], Pages[Pg, R]]) -> Paged[P, Pg, R]:
    """Decorates a :class:`Pages` method as a :class:`Paged` read."""
    return Paged(fn)
