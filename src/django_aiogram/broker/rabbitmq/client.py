"""A connection per URL for the process, and a channel per thread, on pika's thread-safe ``Connection``.

``pika`` was chosen by measurement rather than by which face it matched — see the changelog.
The short version: each driver has one face it must bridge, and the two bridges do not cost the
same. A coroutine reaching pika's thread pays less than a synchronous caller reaching aio-pika's
loop, so the driver a synchronous caller can simply call is also the cheaper one where a
crossing is unavoidable, and the common path is synchronous: a view, a task, a management
command.

pika 1.5 deprecated ``BlockingConnection``, which belonged to the thread that opened it and so
needed one connection per worker thread. Its replacement runs the socket on an I/O thread of its
own and takes calls from any thread, so the process holds **one** connection for each URL it
talks to -- for each URL and ``RABBITMQ_TIMEOUT``, strictly, since the deadline is a connection
parameter -- and every thread opens a channel on the one its settings name.

One for each URL rather than one in all: two bots on different brokers in one process are two
connections, as they must be, and a thread that asked for the second must not close the first
under every thread still using it.

A channel per thread rather than one for the process, and that is not caution: a delivery tag
names a delivery *on one channel*, and so does a publisher confirm. A thread that publishes and
waits for its own confirm on a channel nobody else publishes on can match the answer to the
message without guessing, and a consumer's tags belong to the channel its subscriptions are on.
"""

import itertools
import threading
import time
import weakref
from collections import deque
from contextlib import suppress
from typing import TYPE_CHECKING, Any, TypeVar

from django.core.exceptions import ImproperlyConfigured
from django.core.signals import setting_changed

from django_aiogram.broker.rabbitmq.exceptions import QueueRefusedError
from django_aiogram.config.settings import SETTINGS_NAME

if TYPE_CHECKING:
    from collections.abc import Callable

    from pika.adapters.thread_safe_connection import Channel, Connection
    from pika.frame import Method

__all__ = ('Delivered', 'ThreadChannel', 'channel_for_thread', 'channel_generation', 'close_connections')

#: the calling thread's channel, and the identity it was built for
_local = threading.local()

#: which channel a handle came from. A delivery tag is only meaningful on the channel that
#: issued it, so a handle carries this and settling one from an older channel is refused rather
#: than sent — see `RabbitMQBroker.ack`.
#:
#: Counted for the whole process rather than per thread, and that is not tidiness: per thread,
#: the first channel on *every* thread is generation 1, so a handle made on one and settled on
#: another would pass a check that compares numbers. `apublish` runs on a worker thread, so
#: channels are created on more than one. Unique numbers make the collision impossible instead
#: of relying on handles never crossing
_channels = itertools.count(1)
_generation = threading.local()

#: the process's connections, one for each URL and deadline, read and written under `_lock`
_connections: dict[tuple[str, float], 'Connection'] = {}
#: how many times `close_connections` has cleared them, so an open that straddled a clearing
#: can tell. A list so the functions below can move it without a `global`
_cleared = [0]
_lock = threading.Lock()

#: how often a wait looks at whether the channel is still there to answer it. The answer
#: itself wakes the waiter at once; this only bounds how long a channel that closed under the
#: wait goes unnoticed
_LIVENESS_POLL = 0.05

#: what a publish's answer is recorded as. The two refusals keep the names pika's
#: ``BlockingConnection`` raised for them, because `QueueRefusedError.reason` has carried those
#: names since 4.0 and a caller deciding whether to retry matches on them
_ACK, _NACK, _RETURNED = 'ack', 'NackError', 'UnroutableError'

#: one delivery waiting in a channel's inbox: the queue it came from, pika's method frame, the body
Delivered = tuple[str, Any, bytes]

_R = TypeVar('_R')


class ThreadChannel:
    """One thread's channel: a confirmed publish that waits for its own answer, and an inbox.

    pika's thread-safe channel hands a publisher confirm, a returned message and a delivery to a
    worker thread of its own, so a caller that wants the answer *before it returns* has to wait
    for it. This is that wait, and the bookkeeping that lets it name which publish an answer is
    for: ``on_publish`` gives the tag the broker will confirm, and a ``Basic.Return`` comes ahead
    of the ``Basic.Ack`` for the same message.

    **A call that runs out of time retires the channel.** A timeout ends the caller's wait, not
    the broker's work: a confirm, a ``GetOk``, a ``ConsumeOk`` or a ``CancelOk`` can still arrive,
    and on a channel that goes on being used it would be read as the answer to something else --
    a return matched to the next publish, a delivery nobody holds a handle for, a consumer
    registered twice. A retired channel reads as closed, so the thread's next call opens a new
    one, and closing this one requeues whatever it delivered and nobody settled. That also keeps
    at most one publish waiting on a channel at a time, which is what makes a return unambiguous.
    """

    def __init__(self, channel: 'Channel', deadline: float) -> None:
        """Turn on returns and confirms, which make every publish on this channel answerable."""
        self.raw = channel
        self.deadline = deadline
        self._retired = False
        self._answers = threading.Condition()
        #: tag -> what the broker said, or ``None`` while it has said nothing yet
        self._pending: dict[int, str | None] = {}
        #: tags a ``Basic.Return`` has already been matched to, ahead of their ack
        self._returned: set[int] = set()
        #: what subscriptions delivered and nobody has taken yet: ``(queue, method, body)``.
        #: Filled on pika's worker thread, read by the thread that owns this channel
        self._inbox: deque[Delivered] = deque()
        self._arrived = threading.Condition()
        # the return listener first: a publish made between the two registrations could be
        # returned with nobody listening, and its ack would then read as a success
        channel.add_on_return_callback(self._on_return)
        self.call(channel.confirm_delivery, self._on_confirm)

    @property
    def is_open(self) -> bool:
        """Whether the channel is still there to publish on and take from, and still trusted."""
        return not self._retired and bool(self.raw.is_open)

    def retire(self) -> None:
        """Stop using this channel and close it, without waiting for the close here.

        Closed on a thread of its own: the broker has just failed to answer within the deadline,
        and a close is one more round trip to it.
        """
        self._retired = True
        _close_elsewhere(self)

    def call(self, method: 'Callable[..., _R]', *args: Any, **kwargs: Any) -> '_R':
        """Make a blocking channel call bounded by the deadline, retiring the channel on a timeout."""
        try:
            return method(*args, timeout=self.deadline, **kwargs)
        except TimeoutError:
            self.retire()
            raise

    # ------------------------------------------------------------------ publishing

    def publish(self, queue: str, body: bytes) -> None:
        """Publish persistent and mandatory to the default exchange, and wait for the answer.

        Both flags here, beside the one ``basic_publish``, so nothing calling this can publish
        any other way: persistent so a broker restart does not lose what it confirmed, mandatory
        so a queue that is not there is an error rather than a message the exchange dropped.

        Raises :class:`~django_aiogram.broker.rabbitmq.exceptions.QueueRefusedError` for a nack
        or a return, :class:`TimeoutError` when no answer came within the deadline, and pika's
        own error when the channel closed under the wait -- after which the broker may or may not
        have the message, which is what any unconfirmed publish means.
        """
        from pika import BasicProperties, DeliveryMode  # noqa: PLC0415 - the driver is an extra

        # the driver's own enum rather than the number 2: AMQP spells persistence as a delivery
        # mode, and its stubs will not accept a bare int for it
        properties = BasicProperties(delivery_mode=DeliveryMode.Persistent)
        handed: list[int] = []

        def on_publish(tag: int) -> None:
            """Learn the tag the broker will confirm this publish under.

            Called on pika's I/O thread the moment the frames are handed to the transport, which
            is before any answer for them can arrive.
            """
            with self._answers:
                handed.append(tag)
                self._pending.setdefault(tag, None)
                self._answers.notify_all()

        self.raw.basic_publish('', queue, body, properties=properties, mandatory=True, on_publish=on_publish)
        until = time.monotonic() + self.deadline
        with self._answers:
            while not handed or self._pending.get(handed[0]) is None:
                if not self.is_open:
                    from pika.exceptions import ChannelWrongStateError  # noqa: PLC0415 - the driver is an extra

                    msg = 'the channel closed before the broker answered the publish'
                    raise ChannelWrongStateError(msg)
                left = until - time.monotonic()
                if left <= 0:
                    self.retire()
                    msg = f'RabbitMQ did not answer a publish to {queue!r} within {self.deadline} seconds'
                    raise TimeoutError(msg)
                self._answers.wait(min(left, _LIVENESS_POLL))
            answer = self._pending.pop(handed[0])
        if answer != _ACK:
            raise QueueRefusedError(queue, str(answer))

    def _on_return(self, *_returned: object) -> None:
        """Mark the publish the broker has not answered as returned, ahead of its ack.

        The oldest of them, though there is one at most: the owning thread waits for each answer
        before it publishes again, and a wait that ran out retired the channel.
        """
        with self._answers:
            unanswered = [tag for tag, said in self._pending.items() if said is None and tag not in self._returned]
            if unanswered:
                self._returned.add(min(unanswered))

    def _on_confirm(self, frame: 'Method[Any]') -> None:
        """Record the broker's ack or nack for one tag, or for every tag up to it."""
        from pika.spec import Basic  # noqa: PLC0415 - the driver is an extra

        method = frame.method
        nacked = isinstance(method, Basic.Nack)
        last = int(method.delivery_tag)
        with self._answers:
            covered = [tag for tag in self._pending if tag <= last] if method.multiple else [last]
            for tag in covered:
                if self._pending.get(tag, _ACK) is not None:
                    continue  # nobody is waiting on it, or it was answered already
                if nacked:
                    self._pending[tag] = _NACK
                elif tag in self._returned:
                    self._pending[tag] = _RETURNED
                else:
                    self._pending[tag] = _ACK
                self._returned.discard(tag)
            self._answers.notify_all()

    # ------------------------------------------------------------------ consuming

    def subscribe(self, queue: str) -> str:
        """Consume this queue into the inbox, filed under its name; answer the consumer tag."""
        return self.call(self.raw.basic_consume, queue, self._delivery_into(queue), auto_ack=False)

    def _delivery_into(self, queue: str) -> 'Callable[[object, object, object, bytes], None]':
        """Make the callback that files a delivery under the queue it came from.

        A closure over the name rather than reading ``method.routing_key``: what a message was
        published *with* is not what it was consumed *from* once an exchange is involved, and the
        consumer's budget is kept under the queue it is reading.

        It runs on pika's worker thread, so it writes to this channel's inbox -- an object -- and
        never to anything thread-local: a ``threading.local`` read there is the worker's own.
        """

        def arrived(_channel: object, method: object, _properties: object, body: bytes) -> None:
            """File one delivery under its queue, and wake the take waiting for one."""
            with self._arrived:
                self._inbox.append((queue, method, body))
                self._arrived.notify_all()

        return arrived

    def wait_for_delivery(self, timeout: float) -> None:
        """Return once the inbox holds something, the channel closed or ``timeout`` ran out."""
        until = time.monotonic() + timeout
        with self._arrived:
            while not self._inbox and self.is_open:
                left = until - time.monotonic()
                if left <= 0:
                    return
                self._arrived.wait(min(left, _LIVENESS_POLL))

    def first_for(self, queues: tuple[str, ...]) -> tuple['Delivered | None', list['Delivered']]:
        """Take the oldest delivery for one of these queues, and the ones before it for others.

        Popped from the front until one is found, so a take costs what it skips rather than the
        whole inbox: a backlog of thousands buffered under the unlimited default prefetch is
        drained in a pass, where reading it all and putting the rest back made draining it
        quadratic. What was skipped belongs to queues the caller no longer serves, and is handed
        back for it to give back to the broker. Nothing comes from a channel that is no longer
        open: RabbitMQ has requeued what it held, so a copy handed out here would be a duplicate.
        """
        skipped: list[Delivered] = []
        with self._arrived:
            if not self.is_open:
                return None, skipped
            while self._inbox:
                entry = self._inbox.popleft()
                if entry[0] in queues:
                    return entry, skipped
                skipped.append(entry)
        return None, skipped

    def close(self) -> None:
        """Close the channel, which requeues whatever it delivered and nobody settled."""
        with suppress(Exception):
            self.raw.close(timeout=self.deadline)


class _Slot:
    """What the thread-local holds, so that the thread ending is something that can be noticed.

    A channel lives on the process's connection, which outlives every thread, so a worker thread
    that ended without closing its channel would leave it open -- holding its unacknowledged
    deliveries -- for the life of the process. The slot is referenced by the thread-local alone,
    and a thread's locals go when the thread does, so a finalizer on it is the thread ending.
    """

    def __init__(self, identity: tuple[str, int, float], channel: ThreadChannel) -> None:
        """Hold the channel and what it was built for, and close it once the thread is gone."""
        self.identity = identity
        self.channel = channel
        self.finalizer = weakref.finalize(self, _close_elsewhere, channel)


def _close_elsewhere(channel: ThreadChannel) -> None:
    """Close a channel on a thread of its own: one whose thread is gone, or one being retired.

    A finalizer runs wherever the collector happens to run, pika's I/O thread included, and a
    blocking channel call made *there* waits for the very thread it is blocking. A short-lived
    daemon thread is somewhere that wait is allowed -- and a retired channel's caller, which has
    just waited out the deadline once, is not made to wait for the close as well.
    """
    # a finalizer also runs at exit, where the interpreter refuses new threads; the broker requeues
    # what a channel held once the process's socket goes, which is the outcome the close was for
    with suppress(RuntimeError):
        threading.Thread(target=channel.close, name='django-aiogram-channel-close', daemon=True).start()


def channel_for_thread(url: str, prefetch: int, blocked_timeout: float) -> ThreadChannel:
    """Open or reuse the calling thread's channel, confirmed for publishing.

    **Which queues is not part of this.** A consumer's set moves while it runs -- a client
    arrives, another goes away -- and a channel keyed by the queues would be replaced on every
    such move: closing it requeues every delivery it still holds, so a send that finished
    across the change would be settled against a dead channel and the message delivered again.
    The queues are declared by `RabbitMQBroker` on whichever channel this hands back, which is
    idempotent and costs one round trip the first time each is seen.

    Reused only while every part of its identity still matches. A settings change that moves
    the URL, the prefetch or the deadline has to reach a thread that is not the one running the
    receiver, and comparing here is how it does: that thread rebuilds on its next ask.
    """
    identity = (url, prefetch, blocked_timeout)
    slot: _Slot | None = getattr(_local, 'slot', None)
    if slot is not None and slot.identity == identity and slot.channel.is_open:
        return slot.channel
    if not url:
        msg = f"{SETTINGS_NAME}['RABBITMQ_URL'] is required to talk to RabbitMQ."
        raise ImproperlyConfigured(msg)
    # the one being replaced is closed here: the connection outlives it, so a thread whose
    # settings moved a few times would otherwise hold a channel per move
    _drop_this_threads_channel()
    connection = _connection_for(url, blocked_timeout)
    try:
        raw = connection.channel(timeout=blocked_timeout)
    except TimeoutError:
        # the broker may still open it, and nothing would ever be handed the channel to close:
        # a connection that leaks one per retry is replaced instead, which closes them all
        _retire_connection((url, blocked_timeout), connection)
        raise
    try:
        channel = ThreadChannel(raw, blocked_timeout)
        # always, including zero. Skipping the call is not the same as asking for no limit: a
        # server with `default_consumer_prefetch` configured applies it to a consumer that
        # never sent QoS, so a package documenting 0 as unlimited has to say 0 out loud.
        # Measured, `basic_qos(prefetch_count=0)` is accepted
        channel.call(raw.basic_qos, prefetch_count=prefetch)
    except BaseException:
        # nothing has recorded this channel yet, so nothing else can ever close it
        with suppress(Exception):
            raw.close(timeout=blocked_timeout)
        raise
    # `next` on a process-wide counter, so no two channels anywhere in this process share a
    # number. `itertools.count` is atomic enough for this: the GIL makes a single `next` on it
    # indivisible, which is all that is being relied on
    _generation.count = next(_channels)
    _local.slot = _Slot(identity, channel)
    return channel


def _connection_for(url: str, blocked_timeout: float) -> 'Connection':
    """Answer the process's connection for this URL and deadline, opening it if there is none.

    A connection that has closed -- the broker went away, or dropped it -- is replaced, and the
    connections for other URLs are not touched: threads on those are using them.
    """
    from pika import URLParameters  # noqa: PLC0415 - the driver is an extra
    from pika.adapters.thread_safe_connection import Connection  # noqa: PLC0415 - as above

    identity = (url, blocked_timeout)
    with _lock:
        current = _connections.get(identity)
        if current is not None and current.is_open:
            return current
        # which clearing of the cache this open belongs to: one that `close_connections` ran
        # through while the handshake was under way must not put the connection back after it
        cleared = _cleared[0]
    # opened outside the lock: a connect waits up to the deadline, and holding the lock through it
    # would queue every other thread behind it: with the broker down, the tenth of ten threads
    # publishing would wait ten deadlines rather than one
    parameters = URLParameters(url)
    # pika leaves this unset, measured, and a broker that blocks the connection under
    # resource pressure then holds every publish on it for ever: pika makes a publisher wait
    # for room with no time limit of its own. `publish` runs on request threads, so that is
    # a web worker that never comes back.
    #
    # Unconditionally, and this is the one connection parameter the package takes off a
    # project: `RABBITMQ_TIMEOUT` is the number the consumer's take is capped by and the
    # number the shutdown join is derived from, so a `blocked_connection_timeout` in the URL
    # winning made both of those describe a deadline no call carried -- measured, a URL
    # saying 60 against a setting of 2 left the join at 3 seconds while a blocked publish
    # could sit for a minute. Everything else in the URL is still the project's
    parameters.blocked_connection_timeout = blocked_timeout
    opened = Connection(parameters, timeout=blocked_timeout)
    kept: Connection | None
    stale: Connection | None
    with _lock:
        if _cleared[0] != cleared:
            # the settings this was opened for were let go of while it opened: closing it and
            # refusing is what `close_connections` would have done had it been in the cache
            kept, stale = None, opened
        else:
            raced = _connections.get(identity)
            if raced is not None and raced.is_open:
                # another thread got there first; one connection per URL is the point
                kept, stale = raced, opened
            else:
                kept, stale = opened, raced
                _connections[identity] = opened
    if stale is not None:
        with suppress(Exception):
            stale.close(timeout=blocked_timeout)
    if kept is None:
        from pika.exceptions import ConnectionWrongStateError  # noqa: PLC0415 - the driver is an extra

        msg = 'the connection was closed by a settings change while it opened'
        raise ConnectionWrongStateError(msg)
    return kept


def _retire_connection(identity: tuple[str, float], connection: 'Connection') -> None:
    """Take this connection out of the cache, if it is still the one there, and close it."""
    with _lock:
        if _connections.get(identity) is connection:
            del _connections[identity]
    with suppress(Exception):
        connection.close(timeout=identity[1])


def _drop_this_threads_channel() -> None:
    """Close and forget the calling thread's channel, if it has one."""
    slot: _Slot | None = getattr(_local, 'slot', None)
    if slot is None:
        return
    del _local.slot
    # closed here rather than by the finalizer: this thread is alive and may block on it
    slot.finalizer.detach()
    slot.channel.close()


def channel_generation() -> int:
    """Which channel this thread is on, as a number unique across the process.

    Taken from a process-wide counter whenever a channel is built, so a delivery tag handed out
    before a replacement can be told apart from one handed out after it — and from one handed
    out by another thread, which per-thread numbering could not do.

    ``0`` for a thread that has never opened one, which no handle can carry.
    """
    return int(getattr(_generation, 'count', 0))


def close_connections(**_kwargs: object) -> None:
    """Close the process's connections, and with them every thread's channel.

    pika's thread-safe ``Connection`` may be closed from any thread, so this closes them outright
    rather than asking each owner to: every channel on them closes too, and RabbitMQ requeues what
    those channels delivered and nobody settled. A thread whose channel went this way finds it
    closed on its next call and opens a new one.

    Failures are swallowed on purpose: this runs while things are being torn down, and a
    connection that is already gone is the outcome being asked for.
    """
    _drop_this_threads_channel()
    with _lock:
        closing = list(_connections.values())
        _connections.clear()
        _cleared[0] += 1
    for connection in closing:
        with suppress(Exception):
            connection.close()


def _forget(**kwargs: object) -> None:
    """Drop the connections when the settings that built them change.

    Only for this app's own setting, as the broker registry's receiver is: every
    ``override_settings`` in a project's suite fires this, and closing a connection because an
    unrelated setting moved costs a reconnect for nothing.
    """
    if kwargs.get('setting') == SETTINGS_NAME:
        close_connections()


setting_changed.connect(_forget, dispatch_uid='django_aiogram.broker.rabbitmq.client')
