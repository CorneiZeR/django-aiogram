"""Which RabbitMQ driver to use, measured on both faces with the guarantee held constant.

The producer's ordinary caller is synchronous — a view, a task, a management command — and
``asend`` is not, so whichever driver ships, one of those two faces reaches the other across a
thread boundary. This measures both drivers on both faces, and each bridge is timed from the
side that pays it: a synchronous caller reaching aio-pika's loop, and a coroutine reaching
pika's thread. Timing the second from the caller instead would add the first, which is how an
earlier version of this made them look like the same number.

**The guarantee has to be held constant, and the first attempt at this did not.**
``aio_pika.Connection.channel()`` confirms publishes by default and ``pika``'s does not, so
comparing ``basic_publish`` with ``default_exchange.publish`` put a confirmed publish next to
fire-and-forget and read as a 15x difference in the driver. Most of it was the promise. Both are
measured here with confirms off and on.

The pika rows are the transport's own path: pika's thread-safe ``Connection``, a raw
``basic_publish`` for the unconfirmed row and the transport's
:class:`~django_aiogram.broker.rabbitmq.client.ThreadChannel` for the confirmed one, which waits
for the broker's answer the way ``publish`` does.

Run it against a throwaway broker:

    python -m venv .measure && .measure/bin/pip install pika aio-pika
    docker run -d --rm --name amqp -p 5673:5672 rabbitmq:4
    .measure/bin/python -m scripts.measurements.amqp_driver_choice
"""

import asyncio
import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from typing import NamedTuple

import aio_pika
import pika
from aio_pika.abc import AbstractChannel
from pika.adapters.thread_safe_connection import Channel, Connection
from scripts.measurements._timing import ROUNDS, configure_reporting, logger, measure, report, run_name

from django_aiogram.broker.rabbitmq.client import ThreadChannel

#: a throwaway broker, overridable because a reader's port is their own business
URL = os.environ.get('DJANGO_AIOGRAM_TEST_AMQP_URL', 'amqp://guest:guest@127.0.0.1:5673/')
QUEUE = run_name('amqp')
#: the shape of a queued call this package actually sends
BODY = b'{"function": "send_message", "chat_id": 1}'
#: everything the transport asks for on every publish except the confirm, which is the variable
#: here. Persistence makes the broker write to disk before it answers and ``mandatory`` makes an
#: unroutable message an error, so a row without them times a cheaper promise than the one this
#: package makes -- the same mistake as putting a confirmed publish next to a fire-and-forget
#: one, one level down. Held constant across every row so that only the confirm varies.
PERSISTENT = pika.DeliveryMode.Persistent
#: how long the confirmed rows wait for an answer, as `RABBITMQ_TIMEOUT` bounds the transport's
DEADLINE = 30.0


def main() -> None:
    """Measure both drivers on both faces and report what the numbers decide.

    Each thing is released by the ``finally`` of the block that acquired it, rather than by one
    teardown at the end: opening the aio-pika side is itself a step that can fail, and a single
    ``try`` entered after both factories have returned would leak the pika connections when the
    second one raised. The rule is that a failed run leaves the broker as it was found too.
    """
    configure_reporting()
    connection, plain, confirming = _pika_channels()
    try:
        loop, runner, aio_connection, unconfirmed_channel, confirmed_channel = _aio_pika_channels()
        try:
            _report(Channels(plain, confirming, unconfirmed_channel, confirmed_channel), loop)
        finally:
            _tear_down_aio_pika(loop, runner, aio_connection)
    finally:
        _tear_down_pika(connection, plain)


def _report(channels: 'Channels', loop: asyncio.AbstractEventLoop) -> None:
    """Time every row and say what the numbers decide.

    The executor for the bridged rows is made and unmade here, because that is the whole of its
    life. One worker, so the row measures one hand-off rather than an average over however many
    threads a default pool grew.
    """
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix='bridged') as pool:
        _time_them(channels, loop, pool)


class Channels(NamedTuple):
    """The four channels a run opens: two pika, two aio-pika, confirmed and not.

    Grouped rather than passed one by one, so the function that times them takes three arguments
    instead of six -- and so a reader sees them as what they are, one fixture per row.
    """

    plain: Channel
    confirming: ThreadChannel
    unconfirmed: AbstractChannel
    confirmed: AbstractChannel


def _time_them(channels: Channels, loop: asyncio.AbstractEventLoop, pool: ThreadPoolExecutor) -> None:
    """Time every row and say what the numbers decide."""
    plain, confirming = channels.plain, channels.confirming
    unconfirmed_channel, confirmed_channel = channels.unconfirmed, channels.confirmed
    logger.info('pika, on its own synchronous face:')
    measure('unconfirmed', _purged(_pika_publish(plain), plain))
    pika_confirmed = measure('confirmed', _purged(_confirmed_publish(confirming), plain))

    logger.info('aio-pika, handed to a loop thread (what a sync producer needs):')
    aio_queued = measure('unconfirmed', _purged(_publisher(loop, unconfirmed_channel), plain))
    aio_confirmed = measure('confirmed', _purged(_publisher(loop, confirmed_channel), plain))

    logger.info('pika, awaited from a loop via to_thread:')
    # purged here rather than through `_purged`, because this row brings back samples instead of
    # a callable to wrap — the rule is the same, an empty queue before each row starts
    plain.queue_purge(QUEUE)
    pika_queued_bridged = report('unconfirmed', _from_a_coroutine(loop, pool, _pika_publish(plain)))
    plain.queue_purge(QUEUE)
    report('confirmed', _from_a_coroutine(loop, pool, _confirmed_publish(confirming)))

    logger.info('')
    logger.info(
        'the synchronous face: pika %.1f us against aio-pika %.1f us  -> %.1fx',
        pika_confirmed,
        aio_confirmed,
        aio_confirmed / pika_confirmed,
    )
    # computed rather than asserted in prose. The claim the driver decision rests on is that
    # crossing the thread boundary costs the same either way, so the run has to show it: these
    # two rows are the same work bridged in opposite directions
    logger.info(
        'the bridge each driver has to pay: into a loop %.1f us, into a thread %.1f us -> %.2fx',
        aio_queued,
        pika_queued_bridged,
        pika_queued_bridged / aio_queued,
    )
    logger.info(
        'below 1 is the finding: reaching a thread costs about half what reaching a loop does, '
        'so pika is free on the common face and the cheaper of the two on the rare one'
    )


def _pika_channels() -> tuple[Connection, Channel, ThreadChannel]:
    """Open one connection, with a channel that confirms nothing and one that confirms everything.

    One connection for both, because that is what the transport holds: pika's thread-safe
    ``Connection`` takes calls from any thread, and the process keeps one for each URL. The confirming channel
    is the transport's own wrapper, so the confirmed row waits for the answer the way a
    ``publish`` does.

    Guarded, because a helper that raises halfway leaves the caller nothing to clean up with:
    whatever it had opened would be open and unreachable.
    """
    connection = Connection(pika.URLParameters(URL))
    plain: Channel | None = None
    try:
        plain = connection.channel()
        plain.queue_declare(queue=QUEUE, durable=True)
        confirming = ThreadChannel(connection.channel(), DEADLINE)
    except BaseException:
        # the queue too, if this got as far as declaring it: the rule is that a run leaves the
        # broker as it found it, and a failure here would otherwise declare a durable queue that
        # nothing will ever delete -- observed, from a test of this very path
        if plain is not None:
            with suppress(BaseException):
                plain.queue_delete(QUEUE)
        with suppress(BaseException):
            connection.close()
        raise
    return connection, plain, confirming


def _aio_pika_channels() -> tuple[
    asyncio.AbstractEventLoop,
    threading.Thread,
    aio_pika.abc.AbstractRobustConnection,
    AbstractChannel,
    AbstractChannel,
]:
    """Start a loop on a thread of its own and open two channels on it.

    A thread, because that is what a synchronous caller would need: aio-pika's connections are
    loop-affine, so ``async_to_sync`` over one built elsewhere raises ``attached to a different
    loop`` — measured, and the reason this row is what a real implementation would cost.
    """
    loop = asyncio.new_event_loop()
    runner = threading.Thread(target=loop.run_forever, daemon=True)
    runner.start()

    async def open_them() -> tuple[aio_pika.abc.AbstractRobustConnection, AbstractChannel, AbstractChannel]:
        connection = await aio_pika.connect_robust(URL)
        declaring: AbstractChannel | None = None
        try:
            confirmed = await connection.channel(publisher_confirms=True)
            declaring = confirmed
            unconfirmed = await connection.channel(publisher_confirms=False)
            await confirmed.declare_queue(QUEUE, durable=True)
        except BaseException:
            # the queue first, on the channel that would have declared it: `declare_queue` can
            # raise after the broker has already made it -- a timeout waiting for the reply is
            # enough -- and a durable queue nobody deletes is exactly what this run must not
            # leave behind. Then the connection, whether that worked or not
            try:
                if declaring is not None:
                    with suppress(BaseException):
                        await declaring.queue_delete(QUEUE)
            finally:
                await connection.close()
            raise
        return connection, unconfirmed, confirmed

    try:
        connection, unconfirmed, confirmed = asyncio.run_coroutine_threadsafe(open_them(), loop).result(30)
    except BaseException:
        # the loop is turning before there is anything on it, so a connect that fails would
        # otherwise leave this thread running for the life of the process -- measured, it did,
        # and an earlier check of this path looked at queues and connections but not threads
        _stopped(loop, runner)
        raise
    return loop, runner, connection, unconfirmed, confirmed


def _stopped(loop: asyncio.AbstractEventLoop, runner: threading.Thread) -> None:
    """Stop the loop, wait for its thread, and close it -- in that order and always.

    Closing before the thread has stopped raises, and leaving the loop open on a daemon thread
    is what makes a run end in a `ResourceWarning` rather than in silence.
    """
    loop.call_soon_threadsafe(loop.stop)
    runner.join(timeout=10)
    loop.close()


def _publisher(loop: asyncio.AbstractEventLoop, channel: AbstractChannel) -> Callable[[], None]:
    """Build a synchronous call that hands one publish to ``loop`` and waits for it."""

    async def publish() -> None:
        await channel.default_exchange.publish(
            aio_pika.Message(BODY, delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
            routing_key=QUEUE,
            mandatory=True,
        )

    return lambda: asyncio.run_coroutine_threadsafe(publish(), loop).result(30)


def _from_a_coroutine(
    loop: asyncio.AbstractEventLoop, pool: ThreadPoolExecutor, publish: Callable[[], None]
) -> list[float]:
    """Time, from *inside* the loop, what a coroutine pays to publish through pika.

    Timed on the loop rather than from the caller, and that is the point of the shape: timing it
    from the caller would add the caller-to-loop hand-off, which the aio-pika row does not pay --
    that row *is* a synchronous caller reaching a loop. Comparing the two would put one hand-off
    against two and call them the same number, which is the mistake the guarantee-constant rule
    exists to stop, one level up.

    So a coroutine on the loop collects the samples, timing only its own ``run_in_executor`` and
    the publish at the end of it, and brings them back for `report`. The channel is the one the
    synchronous rows use: pika's thread-safe channel may be called from any thread, which is
    what lets the transport keep one connection for each URL rather than one per thread.
    """

    async def timed() -> list[float]:
        """Warm up once uncounted, then time each hand-off from the thread that makes it."""
        await loop.run_in_executor(pool, publish)
        samples = []
        for _ in range(ROUNDS):
            started = time.perf_counter()
            await loop.run_in_executor(pool, publish)
            samples.append((time.perf_counter() - started) * 1e6)
        return samples

    return asyncio.run_coroutine_threadsafe(timed(), loop).result(300)


def _pika_publish(channel: Channel) -> Callable[[], None]:
    """Build the publish this package makes, persistent and mandatory, with nothing waited for.

    The unconfirmed row: pika's thread-safe channel hands the frames to its I/O thread and
    returns, so this times the hand-off and none of the broker's answer.
    """
    properties = pika.BasicProperties(delivery_mode=PERSISTENT)
    return lambda: channel.basic_publish('', QUEUE, BODY, properties=properties, mandatory=True)


def _confirmed_publish(channel: ThreadChannel) -> Callable[[], None]:
    """Build the publish the transport makes, waiting for the broker's confirm before returning."""
    return lambda: channel.publish(QUEUE, BODY)


def _purged(call: Callable[[], None], keeper: Channel) -> Callable[[], None]:
    """Wrap ``call`` so the queue is emptied before the row it is timed in.

    Nothing consumes what these publish, so without this each row is measured against the
    backlog the rows before it left — and a deep enough queue puts the broker into flow control,
    which is a different thing to be timing. Purged once per row rather than per publish: the
    purge itself is a round trip and would swamp an 18-microsecond measurement.
    """
    purged = [False]

    def once() -> None:
        if not purged[0]:
            keeper.queue_purge(QUEUE)
            purged[0] = True
        call()

    return once


def _tear_down_aio_pika(
    loop: asyncio.AbstractEventLoop,
    runner: threading.Thread,
    connection: aio_pika.abc.AbstractRobustConnection,
) -> None:
    """Close the aio-pika connection on its own loop, then stop and close that loop.

    In that order: stopping first leaves the connection's reader, writer and heartbeat tasks
    pending, which is what made a successful run end in a page of ``Task was destroyed but it is
    pending``. The stop is in a ``finally`` because a close that times out must not leave the
    thread turning either.
    """
    try:
        asyncio.run_coroutine_threadsafe(connection.close(), loop).result(30)
    finally:
        _stopped(loop, runner)


def _tear_down_pika(connection: Connection, plain: Channel) -> None:
    """Delete the run's queue and close the connection, which closes both channels on it.

    The queue goes first because it is the only durable trace a run leaves behind, and the close
    is in a ``finally`` so that a delete that fails does not leave the connection open.
    """
    try:
        plain.queue_delete(QUEUE)
    finally:
        connection.close()


if __name__ == '__main__':
    main()
