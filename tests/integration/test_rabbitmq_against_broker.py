"""The RabbitMQ transport against a real broker, because it has no in-memory double.

Every case here needs a server, which is the difference from the Redis transports: fakeredis
answers for those well enough that only the awkward questions come here. So this module is
gated as a whole, and the conformance suite covers this transport against the same server —
what is left for here is what the contract cannot ask.

The kill test is the reason the module exists. RabbitMQ returns an unacknowledged message when
the channel that held it drops, and that is the whole of this transport's crash safety: no
in-flight list, no worker name, nothing for a restart to reclaim. Dropping the connection is
what a killed worker does to it, so that is what this arranges.
"""

import asyncio
import gc
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from django.test import override_settings

from django_aiogram.broker.rabbitmq import RabbitMQBroker
from django_aiogram.broker.rabbitmq.client import close_connections
from django_aiogram.broker.rabbitmq.exceptions import QueueRefusedError
from django_aiogram.wire.serializers import JsonSerializer

from .conftest import AMQP_QUEUE

pytestmark = pytest.mark.integration
# the driverless tests below need no broker but do need the driver, which a job without the
# rabbitmq extra does not install
pika = pytest.importorskip('pika')


def payload(chat_id):
    return JsonSerializer().dumps({'function': 'send_message', 'chat_id': chat_id})


def settings_for(url):
    return {'TOKEN': '42:x', 'RATE_LIMIT': None, 'RABBITMQ_URL': url, 'RABBITMQ_QUEUE': AMQP_QUEUE}


def connection_for(url, deadline=10.0):
    """The process's connection for this URL and deadline, as the transport keys them."""
    from django_aiogram.broker.rabbitmq import client

    return client._connections[(url, deadline)]


@pytest.fixture
def broker(broker_channel, amqp_url):
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        yield RabbitMQBroker()


def test_a_message_a_killed_worker_held_comes_back(broker, broker_channel, amqp_url):
    """The transport's entire crash-safety story, arranged the way a kill arranges it.

    The message is taken and never settled, and then the connection holding it goes away. No
    reclaim is called, no worker is named and nothing is written down: RabbitMQ puts it back
    because the channel that owed an acknowledgement is gone.

    A second broker takes it, which is the replacement container — and it does not have to be
    the same one, which is what `needs_identity` being false means.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(7)])
        taken = broker.take_nowait()
        assert taken is not None, 'the message was not delivered in the first place'
        assert broker.inflight_depth() == 1

        close_connections()  # what dying does to a worker's channel

        replacement = RabbitMQBroker()
        again = replacement.take_nowait()

        assert again is not None, 'an unacknowledged message did not come back'
        assert again.payload == payload(7)
        assert replacement.reclaim() is None, 'this transport claims to need a reclaim'


def test_an_acknowledged_message_does_not_come_back_after_a_reconnect(broker, amqp_url):
    """The other half: settled work must not return, or every restart would resend.

    The same drop as above, so the two differ only in the acknowledgement — which is the thing
    being tested.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(8)])
        taken = broker.take_nowait()
        assert taken is not None
        broker.ack(taken.handle)

        close_connections()

        assert RabbitMQBroker().take_nowait() is None, 'an acknowledged message came back'


def test_a_release_puts_it_back_at_once(broker, amqp_url):
    """`basic_nack` with requeue, and no waiting for an idle threshold.

    Worth asserting against a server because this is the one transport where giving a message
    up is a single command: the Redis list leaves it in place and a stream has to move an idle
    counter first.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(9)])
        taken = broker.take_nowait()
        assert taken is not None

        broker.release(taken.handle)

        assert broker.inflight_depth() == 0, 'a released message is still counted as in flight'
        again = broker.take_nowait()
        assert again is not None, 'a released message was lost'
        assert again.payload == payload(9)


def test_depth_counts_what_is_ready_and_inflight_counts_what_is_held(broker, amqp_url):
    """The two numbers answer different questions, and AMQP only reports one of them.

    `message_count` is ready messages — measured, it reads 0 while a message is out with a
    consumer — so the in-flight count is this broker's own tally. Asserted together because
    the pair is what a queue-depth alert reads.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(1), payload(2), payload(3)])

        assert broker.depth() == 3
        assert broker.inflight_depth() == 0

        taken = broker.take_nowait()
        assert taken is not None

        assert broker.depth() == 2, 'a delivered message is still counted as waiting'
        assert broker.inflight_depth() == 1
        assert broker.depth() + broker.inflight_depth() == 3, 'a message went missing'


def test_a_publish_that_cannot_be_routed_raises(broker, broker_channel, amqp_url):
    """Confirmed and mandatory, so a message with nowhere to go is an error.

    Arranged by deleting the queue behind the broker's back, which is what an operator doing
    housekeeping does. Without `mandatory` the exchange would drop it silently and `send()`
    would return an id for a message that never existed.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(1)])  # opens the channel and declares the queue
        broker_channel.queue_delete(queue=AMQP_QUEUE)

        with pytest.raises(QueueRefusedError) as refused:
            broker.publish([payload(2)])

        assert refused.value.queue == AMQP_QUEUE, refused.value.queue
        # the pair, not just the queue: a caller deciding whether to retry reads what the
        # broker said, and reading it out of the sentence is what this attribute replaced
        assert refused.value.reason, 'the refusal carries no reason from the broker'
        assert refused.value.reason in str(refused.value), 'the reason left the message'
        assert AMQP_QUEUE in str(refused.value), str(refused.value)
        assert refused.value.reason == 'UnroutableError', refused.value.reason

        # and the return belonged to that publish: the next one, to a queue that is back, is
        # answered by its own confirm rather than by what the refused one left behind
        broker_channel.queue_declare(queue=AMQP_QUEUE, durable=True)
        broker.publish([payload(3)])
        assert broker.depth() == 1, 'the publish after a refusal did not arrive'


def test_a_publish_the_broker_rejects_raises(broker, broker_channel, amqp_url):
    """A nack is the broker declining the message, and it is a refusal like a return is.

    Arranged with a queue that holds nothing and rejects what overflows it: RabbitMQ answers a
    publish to it with `Basic.Nack`. The queue is swapped behind the broker's back, after its
    channel has declared the plain one, which is the same housekeeping as the case above.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(1)])  # opens the channel and declares the queue
        broker_channel.queue_delete(queue=AMQP_QUEUE)
        broker_channel.queue_declare(
            queue=AMQP_QUEUE, durable=True, arguments={'x-max-length': 0, 'x-overflow': 'reject-publish'}
        )

        with pytest.raises(QueueRefusedError) as refused:
            broker.publish([payload(2), payload(3)])

        assert refused.value.reason == 'NackError', refused.value.reason
        assert refused.value.queue == AMQP_QUEUE, refused.value.queue

        broker_channel.queue_delete(queue=AMQP_QUEUE)
        broker_channel.queue_declare(queue=AMQP_QUEUE, durable=True)
        broker.publish([payload(4)])
        assert broker.depth() == 1, 'the publish after a nack did not arrive, or the batch went on past it'


def test_threads_publishing_at_once_each_get_their_own_answers(broker, amqp_url):
    """Many threads publishing through one broker at once, each waiting for its own confirm.

    The confirms come back on pika's worker thread and are matched to a publish by delivery tag,
    so this is where a matching mistake would show: a publish left waiting for an answer that was
    given to another, or one released before the broker had answered it. Every publish has to
    return, and the queue has to hold exactly as many messages as were published.
    """
    threads, each = 8, 25
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(0)])  # declares the queue before the threads race to

        def publish_many(start):
            for n in range(each):
                broker.publish([payload(start + n)])

        with ThreadPoolExecutor(max_workers=threads) as pool:
            for done in [pool.submit(publish_many, t * 1000) for t in range(threads)]:
                done.result(timeout=60)

        assert broker.depth() == 1 + threads * each, broker.depth()


def test_the_awaited_halves_work_off_the_loop(broker, amqp_url):
    """`apublish` and `adepth` go through a thread, because the driver is synchronous.

    That hand-off is the price the driver decision put on this face — 76 to 83 microseconds,
    measured, against the 118 to 127 the other driver would have charged the synchronous caller
    on its face instead. Worth a case because a thread waiting on a driver that answers on
    threads of its own is exactly the combination that deadlocks when it is done wrong.

    The depths alone cannot say whether the hand-off happened: they would read the same if
    `apublish` called `publish` inline on the loop's own thread. So the thread each synchronous
    half ran on is recorded, and none of them may be the loop's.
    """
    # one list per method, not one between them: a single list is non-empty as soon as *either*
    # half reaches its synchronous method, so a half that stopped calling its own would leave the
    # assertion looking satisfied by the other one
    publishing: list[int] = []
    measuring: list[int] = []
    published, measured = RabbitMQBroker.publish, RabbitMQBroker.depth

    def watched_publish(self, payloads):
        publishing.append(threading.get_ident())
        return published(self, payloads)

    def watched_depth(self):
        measuring.append(threading.get_ident())
        return measured(self)

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):

        async def on_a_loop():
            await broker.apublish([])
            after_nothing = await broker.adepth()
            await broker.apublish([payload(11), payload(12)])
            return threading.get_ident(), after_nothing, await broker.adepth(), await broker.ainflight_depth()

        RabbitMQBroker.publish, RabbitMQBroker.depth = watched_publish, watched_depth
        try:
            loop_thread, after_nothing, after_two, inflight = asyncio.run(on_a_loop())
        finally:
            RabbitMQBroker.publish, RabbitMQBroker.depth = published, measured

        assert after_nothing == 0, 'awaiting an empty publish queued something'
        assert after_two == 2, 'the awaited publishes did not arrive'
        assert inflight == 0

        assert publishing, 'apublish never reached publish, so this proves nothing about it'
        assert measuring, 'adepth never reached depth, so this proves nothing about it'
        assert loop_thread not in publishing, f'publish ran on the loop thread: {publishing}'
        assert loop_thread not in measuring, f'depth ran on the loop thread: {measuring}'


def test_waiting_for_a_message_returns_without_one(broker, amqp_url):
    """`take` has to give the consumer its turn back, or a shutdown waits for traffic."""
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        assert broker.take(0.2) is None

        broker.publish([payload(5)])
        taken = broker.take(2)

        assert taken is not None, 'a published message did not arrive within the timeout'
        assert taken.payload == payload(5)


def test_the_prefetch_is_always_stated_even_when_it_is_unlimited(broker, amqp_url, monkeypatch):
    """Skipping `basic_qos` is not the same as asking for no limit.

    A server with `default_consumer_prefetch` configured applies it to a consumer that never
    sent QoS, so a package documenting 0 as unlimited has to say 0 out loud — otherwise the
    documented default is whatever the operator's `rabbitmq.conf` happens to say, silently.
    """
    from pika.adapters.thread_safe_connection import Channel

    asked: list[int] = []
    original = Channel.basic_qos

    def recording(self, prefetch_size=0, prefetch_count=0, **kwargs):
        asked.append(prefetch_count)
        return original(self, prefetch_size, prefetch_count, **kwargs)

    monkeypatch.setattr(Channel, 'basic_qos', recording)

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(1)])

    assert asked == [0], f'prefetch was not stated to the broker: {asked}'


def test_a_blocked_connection_cannot_hold_a_call_for_ever(broker, amqp_url):
    """pika leaves `blocked_connection_timeout` unset, and this transport does not.

    RabbitMQ blocks a publisher's connection under memory or disk pressure, and a blocked
    connection with no timeout holds every synchronous call on it indefinitely — on a request
    thread, that is a web worker that never comes back. Asserted on the parameters the
    connection was built with, because the condition itself needs a broker under pressure.

    Both halves of the precedence, because it is the one pika parameter the package takes off a
    project and the reason is arithmetic rather than taste: `RABBITMQ_TIMEOUT` is what the take is
    capped by and what the shutdown join is derived from.
    """

    with override_settings(TELEGRAM_BOT_DEFAULTS={**settings_for(amqp_url), 'RABBITMQ_TIMEOUT': 3}):
        broker.publish([payload(1)])

        # `_connection.params` because the thread-safe `Connection` wraps a `SelectConnection`
        # and does not expose the parameters it was built with — there is no public accessor
        assert connection_for(amqp_url, 3.0)._connection.params.blocked_connection_timeout == 3.0

    # and the setting wins over the URL, which is the way round it did *not* go before 4.0. The
    # consumer's take is capped by this number and `start_tgbot` derives its join from it, so a URL
    # overriding it left both describing a deadline no call carried: measured, a URL saying 60
    # against a setting of 2 left the join at 3 seconds while a blocked publish could sit for a
    # minute. Every other pika parameter in the URL is still the project's
    explicit = f'{amqp_url}?blocked_connection_timeout=7'
    with override_settings(TELEGRAM_BOT_DEFAULTS={**settings_for(explicit), 'RABBITMQ_TIMEOUT': 3}):
        RabbitMQBroker().publish([payload(2)])

        assert connection_for(explicit, 3.0)._connection.params.blocked_connection_timeout == 3.0, (
            'a URL overrode the setting the take cap and the shutdown join are computed from'
        )


def test_a_settings_change_closes_the_channel_another_thread_opened(broker, amqp_url):
    """One connection for the process, so closing it reaches every thread's channel.

    A settings change has to reach channels this thread did not open: a worker thread's channel
    built for the old URL would otherwise go on publishing there. pika's thread-safe `Connection`
    may be closed from any thread, so the receiver closes it outright, and the worker finds its
    channel closed on its next call and opens one on the new connection.

    Asserted on the worker's channel itself, and then on a publish from the same worker: a
    worker that held on to its dead channel would fail that publish rather than reconnect.
    """
    from django_aiogram.broker.rabbitmq import client

    worker = ThreadPoolExecutor(max_workers=1)
    try:
        with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):

            def publish_and_report(chat_id):
                broker.publish([payload(chat_id)])
                return client._local.slot.channel

            theirs = worker.submit(publish_and_report, 1).result(timeout=30)
            assert theirs.is_open, 'the worker has no open channel, so there is nothing to reach'

            client.close_connections()

            assert not theirs.is_open, "the worker's channel outlived the connection it was on"
            before = broker.depth()
            replacement = worker.submit(publish_and_report, 2).result(timeout=30)

            assert replacement is not theirs, 'the worker kept the closed channel'
            assert broker.depth() == before + 1, 'a publish after a settings change did not arrive'
    finally:
        worker.shutdown(wait=True)


def test_a_second_url_does_not_close_the_first(broker, amqp_url):
    """Two bots on two brokers in one process are two connections, and neither closes the other.

    A consumer thread on one URL holds a channel, with deliveries on it, while a web thread
    publishes for a bot on another. One connection for the whole process would be replaced on that
    publish, closing the consumer's channel under it and requeueing everything it holds -- on
    every alternation. Arranged with the same server under a second URL, which differs only in a
    parameter pika reads: what makes it a second connection is the URL, not the host.
    """
    from django_aiogram.broker.rabbitmq import client

    other = f'{amqp_url}?heartbeat=30'
    worker = ThreadPoolExecutor(max_workers=1)
    try:
        with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
            broker.publish([payload(1)])
            taken = broker.take(2.0)
            assert taken is not None, 'the message was not delivered in the first place'
            first = connection_for(amqp_url)

            # a bot on the second URL, from another thread and without leaving these settings:
            # `override_settings` would close every connection on the way in, which is not what
            # a second bot in a running process does
            worker.submit(client.channel_for_thread, other, 0, 10.0).result(timeout=30)

            assert connection_for(other) is not first, "the second URL shares the first one's connection"
            assert first.is_open, 'opening a connection for the second URL closed the first'
            assert broker.inflight_depth() == 1
            broker.ack(taken.handle)
            assert broker.inflight_depth() == 0, "the settle was refused: the consumer's channel was closed"
    finally:
        worker.shutdown(wait=True)


def test_a_channel_open_that_runs_out_of_time_replaces_the_connection(broker, amqp_url, monkeypatch):
    """The broker may open the channel after the wait ended, and nobody could ever close it.

    The open schedules the channel before it waits for `OpenOk`, so a timeout leaves one the
    broker may still open -- with no object anywhere to close it by. A connection collecting one
    per retry is replaced instead, which closes whatever it holds.
    """
    from pika.adapters.thread_safe_connection import Connection

    from django_aiogram.broker.rabbitmq import client

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(1)])  # the connection exists before the open that times out
        connection = connection_for(amqp_url)
        # this thread's channel only, so the next publish opens a channel on the same connection
        client._drop_this_threads_channel()

        def late(self, timeout=None):
            raise TimeoutError

        monkeypatch.setattr(Connection, 'channel', late)
        with pytest.raises(TimeoutError):
            broker.publish([payload(2)])

        assert (amqp_url, 10.0) not in client._connections, 'the connection that timed out is still cached'
        assert not connection.is_open, 'the connection that may hold an orphaned channel was left open'


def test_a_connection_opened_across_a_settings_change_is_not_kept(broker, amqp_url, monkeypatch):
    """`close_connections` that runs while a connection is opening must not be undone by it.

    The handshake runs outside the lock, so a settings change can clear the cache in the middle
    of it. Put back afterwards, the connection would outlive the settings that asked for it, open
    to a URL nobody uses any more.
    """
    from pika.adapters import thread_safe_connection

    from django_aiogram.broker.rabbitmq import client

    opened: list[object] = []

    class Straddling(thread_safe_connection.Connection):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            opened.append(self)
            client.close_connections()  # what a settings change does while the handshake runs

    monkeypatch.setattr(thread_safe_connection, 'Connection', Straddling)

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        from pika.exceptions import ConnectionWrongStateError

        with pytest.raises(ConnectionWrongStateError):
            broker.publish([payload(1)])

        assert opened, 'no connection was opened, so this proves nothing'
        assert not client._connections, f'the straddling connection was cached: {client._connections}'
        assert not opened[0].is_open, 'the straddling connection was left open'


def test_a_cancel_that_runs_out_of_time_leaves_nothing_stale(broker, amqp_url, monkeypatch):
    """A drain's cancel that times out retires the channel, and the next read starts afresh.

    Forgetting the subscriptions *before* the cancel, as a first version did, left their tags
    recorded against nothing: the next read on a new channel found its queue already "subscribed"
    and never registered a consumer, so it waited out every take with a message on the queue.
    """
    from pika.adapters.thread_safe_connection import Channel

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        assert broker.take(0.2) is None  # subscribes to the queue

        original = Channel.basic_cancel

        def late(self, *args, **kwargs):
            raise TimeoutError

        monkeypatch.setattr(Channel, 'basic_cancel', late)
        with pytest.raises(TimeoutError):
            broker.take_nowait()
        monkeypatch.setattr(Channel, 'basic_cancel', original)

        broker.publish([payload(3)])
        taken = broker.take(2.0)

        assert taken is not None, 'the read after a timed-out cancel never subscribed again'
        assert taken.payload == payload(3)


def test_a_handle_from_another_broker_is_refused(broker, amqp_url):
    """A delivery tag is an integer this channel assigned, so anything else came from elsewhere.

    The Redis list makes the same refusal for the same reason: saying so beats letting the
    driver complain about a type it was handed, which is a traceback naming a method.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        with pytest.raises(TypeError, match='delivery tag'):
            broker.ack(b'a redis payload')

        with pytest.raises(TypeError, match='delivery tag'):
            broker.release('not a tag')


def test_taking_again_after_the_connection_was_replaced(broker, amqp_url):
    """Subscriptions belong to the channel they were registered on.

    `take` keeps them between calls, because resubscribing per take would cancel and register
    on every loop. Keep them across a *connection* being replaced and the next take waits on an
    inbox nothing fills any more -- empty for as long as the consumer runs, with a message on the
    queue. Settings moving under a running consumer is a live path, not a theoretical one.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(1)])
        first = broker.take(2)
        assert first is not None, 'the first take found nothing'
        # settled before the drop, or the transport correctly returns it to the queue and the
        # take below gets *that* message — which would say nothing about the subscriptions
        broker.ack(first.handle)

        close_connections()

        broker.publish([payload(2)])
        again = broker.take(2)

        assert again is not None, 'the take after a replaced connection found nothing'
        assert again.payload == payload(2)


def test_a_channel_the_broker_closed_is_replaced_on_the_same_connection(broker, amqp_url):
    """A closed channel is replaced, and the connection under it is not.

    Arranged by closing the *channel* and leaving the connection up, which is what a broker
    does when it takes exception to something on that channel — a `queue_declare` against a
    queue declared with different arguments, most often. `channel_for_thread` then sees a
    channel that is not open and builds a replacement.

    The connection is the process's, and every other thread's channel is on it: replacing it
    over one thread's channel error would close all of theirs and requeue what they hold.
    """
    from django_aiogram.broker.rabbitmq import client

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(1)])
        connection, stranded = connection_for(amqp_url), client._local.slot.channel
        stranded.raw.close()
        assert connection.is_open, 'closing the channel closed the connection, so nothing is being tested'

        broker.publish([payload(2)])

        assert client._local.slot.channel is not stranded, 'the closed channel was not replaced'
        assert connection_for(amqp_url) is connection, 'a channel error replaced the whole connection'
        assert broker.depth() == 2, 'a publish was lost across the replacement'


def test_a_tag_from_a_replaced_channel_is_not_sent(broker, amqp_url, caplog):
    """A delivery tag means something only on the channel that issued it.

    Settling with a tag from a channel that has been replaced would acknowledge whichever
    delivery now holds that number on the new one — or draw `PRECONDITION_FAILED - unknown
    delivery tag`, which closes the channel and takes the rest of the work with it. Neither is
    a thing to do with a send that finished across a reconnect.

    So nothing is sent, and that is the safe half: the channel that owed the acknowledgement
    dropped, so RabbitMQ has already put the message back. The message coming back is what the
    second half asserts.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(4)])
        taken = broker.take_nowait()
        assert taken is not None

        close_connections()

        with caplog.at_level('WARNING', logger='django_aiogram'):
            broker.ack(taken.handle)

        assert 'its channel was replaced' in caplog.text, caplog.text
        again = broker.take_nowait()
        assert again is not None, 'the message was neither settled nor returned'
        assert again.payload == payload(4)
        assert again.handle != taken.handle, 'the same handle came back, so nothing was reissued'


def test_a_channel_whose_setup_fails_is_closed(broker, amqp_url, monkeypatch):
    """A channel opened and then abandoned mid-setup is one nothing can ever close.

    It is not in the thread's slot, so neither shutdown nor a settings change reaches it, and
    the connection under it outlives every thread. A project retrying past the failure would
    leak a channel per attempt.
    """
    from pika.adapters.thread_safe_connection import Channel

    from django_aiogram.broker.rabbitmq import client

    opened: list[Channel] = []

    def refuse(self, *args, **kwargs):
        opened.append(self)
        msg = 'the broker disagreed about the prefetch'
        raise RuntimeError(msg)

    monkeypatch.setattr(Channel, 'basic_qos', refuse)

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        with pytest.raises(RuntimeError):
            broker.publish([payload(1)])

        # inside the settings, not after them: leaving `override_settings` closes the connection,
        # and every channel on it with it, so out there a leaked channel reads as closed too
        assert opened, 'the setup was never reached, so this proves nothing'
        assert not opened[0].is_open, 'the abandoned channel was left open'
        assert getattr(client._local, 'slot', None) is None, 'it was recorded anyway'


def test_a_channel_whose_thread_is_gone_is_closed(broker, amqp_url):
    """The connection outlives every thread, so a thread's channel cannot simply be dropped.

    A worker thread that ends without closing its channel would leave it open on the process's
    connection for the life of the process, holding whatever it delivered and nobody settled.
    The slot the thread-local holds closes it once the thread is gone.

    Arranged with a pool of one, shut down. After that there is no thread and no thread-local,
    so the channel closing is the finalizer doing its job and nothing else.
    """
    from django_aiogram.broker.rabbitmq import client

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        pool = ThreadPoolExecutor(max_workers=1)

        def publish_and_report():
            broker.publish([payload(21)])
            return client._local.slot.channel

        channel = pool.submit(publish_and_report).result(timeout=30)
        assert channel.is_open

        pool.shutdown(wait=True)
        gc.collect()

        # the close runs on a thread of its own, so it is waited for rather than assumed
        deadline = time.monotonic() + 10
        while channel.is_open and time.monotonic() < deadline:
            time.sleep(0.05)
        assert not channel.is_open, 'the channel outlived the thread that owned it'
        assert connection_for(amqp_url).is_open, 'closing a dead thread closed the connection too'


def test_the_in_flight_count_forgets_a_lost_channel(broker, amqp_url):
    """An unacknowledged delivery goes back to the queue when its channel closes.

    So it is no longer this worker's work, and counting it as in flight is wrong twice over:
    the number is too high, and it grows by one per reconnect. Taking the requeued message
    again would then be counted as a second delivery of something this process holds once.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(3)])
        assert broker.take_nowait() is not None, 'the message was not delivered'
        assert broker.inflight_depth() == 1

        close_connections()

        again = broker.take_nowait()

        assert again is not None, 'the requeued message did not come back'
        assert broker.inflight_depth() == 1, 'the handle from the closed channel is still counted'


def test_two_threads_never_share_a_channel_number(amqp_url):
    """A handle from one thread must not look current on another.

    The number in a handle says which channel issued the tag, and per-thread numbering would
    make the first channel on every thread number 1 — so a handle made on one thread and
    settled on another would pass a check that compares numbers. `apublish` opens a channel on
    a worker thread, so more than one thread opens them here.

    Asserted on the numbers rather than on a settle, because the collision is what makes the
    settle unsafe and it is the thing that can be observed directly.
    """
    from django_aiogram.broker.rabbitmq import client

    seen: list[int] = []

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker = RabbitMQBroker()
        broker.publish([payload(1)])
        seen.append(client.channel_generation())

        def on_another_thread():
            broker.publish([payload(2)])
            return client.channel_generation()

        worker = ThreadPoolExecutor(max_workers=1)
        try:
            seen.append(worker.submit(on_another_thread).result(timeout=30))
        finally:
            worker.shutdown(wait=True)

    assert 0 not in seen, f'a thread reported no channel at all: {seen}'
    assert len(set(seen)) == len(seen), f'two threads share a channel number: {seen}'


@pytest.fixture
def clean_queue(amqp_url):
    """Delete the queue before and after, each time on a connection made for the purpose.

    Not `broker_channel`, which every other case here uses: that fixture holds one channel for
    the length of the test, and a case that restarts the broker leaves it pointing at a
    connection that no longer exists — so the tidying up would raise instead of tidying.
    """
    import pika

    def wipe():
        connection = pika.Connection(pika.URLParameters(amqp_url))
        connection.channel().queue_delete(queue=AMQP_QUEUE)
        connection.close()

    wipe()
    try:
        yield
    finally:
        close_connections()
        wipe()


def test_a_confirmed_publish_survives_the_broker_going_away(amqp_url, amqp_container, restart_container, clean_queue):
    """The confirm is not an fsync barrier, so what it promises has to be tested by taking the
    broker away.

    `RabbitMQ.md` says the publish is persistent, mandatory and confirmed, and that the confirm
    means the broker has taken responsibility rather than that the bytes are on a disk. Nothing
    tested it, and the two one-line regressions that would break it — a publish without
    `delivery_mode=Persistent`, a queue declared non-durable — are both invisible to every other
    case here, because a message that never leaves memory is indistinguishable from a durable one
    until the memory goes.

    **Arranged with nothing consuming**, which is the whole point. With a consumer attached a
    confirm can follow the consume-and-acknowledge rather than the store, so a passing round trip
    would prove nothing about a restart — and a restart with no consumer is the case an operator
    actually has.
    """

    def answering():
        import pika

        connection = pika.Connection(pika.URLParameters(amqp_url))
        connection.close()
        return True

    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        RabbitMQBroker().publish([payload(11)])
        # before the restart, not after: this is what the process holds, and a connection to a
        # broker that has gone is not a connection this package should be asked to notice
        close_connections()

        restart_container(amqp_container, answering)

        taken = RabbitMQBroker().take(30)

        assert taken is not None, 'a confirmed publish did not survive the broker restarting'
        assert taken.payload == payload(11), 'something came back, but not the message published'


def test_a_send_that_finished_across_a_queue_set_change_is_still_settled(broker, broker_channel, amqp_url):
    """A client arriving or leaving must not turn finished sends into duplicates.

    `Delivery.serve` moves the set while sends are in flight, and a channel keyed by that set
    would be replaced on the next read: closing it requeues every unacknowledged delivery, and
    the acknowledgement that follows names a generation that is gone. The message a real person
    has already received is then delivered again.

    So the set is not part of the channel's identity, and this is the sequence that proves it:
    take from two queues, read from one, and settle what the first read handed over.
    """
    beside = f'{AMQP_QUEUE}-also'
    broker_channel.queue_declare(queue=beside, durable=True)
    try:
        with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
            broker.publish([payload(1)])
            taken = broker.take(1.0, (AMQP_QUEUE, beside))
            assert taken is not None, 'the message was not delivered in the first place'

            # the set shrinks, which is what a client going away does to a lane
            assert broker.take(0.5, (AMQP_QUEUE,)) is None, 'something else was waiting on the queue'
            broker.ack(taken.handle)

            assert broker.inflight_depth() == 0, 'the settle was refused, so the message will come back'
            assert broker.take_nowait((AMQP_QUEUE,)) is None, 'a finished send was redelivered'
    finally:
        broker_channel.queue_delete(queue=beside)


def test_publishing_from_another_thread_does_not_disturb_the_consumer(broker, broker_channel, amqp_url):
    """One broker instance is shared, and a channel belongs to the thread that opened it.

    A runtime group hands the same broker to every bot on its profile, so a web thread
    publishing through it reaches `_channel()` -- and everything registered on a channel is
    registered on *that thread's*. Read off the instance, a publisher would see a channel that
    is not the consumer's, drop its subscriptions and its deliveries, and take its handles out
    of the in-flight count: a settle then refused, a message left unacknowledged, and a depth
    answering for a channel that has taken nothing.
    """
    with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
        broker.publish([payload(1)])
        taken = broker.take(1.0, (AMQP_QUEUE,))
        assert taken is not None, 'the message was not delivered in the first place'
        assert broker.inflight_depth() == 1

        elsewhere = ThreadPoolExecutor(max_workers=1)
        try:
            # a publish from a thread with no channel of its own, which is every web worker
            elsewhere.submit(broker.publish, [payload(2)]).result(timeout=30)
        finally:
            elsewhere.shutdown(wait=True)

        assert broker.inflight_depth() == 1, "a publisher dropped the consumer's in-flight handle"
        broker.ack(taken.handle)
        assert broker.inflight_depth() == 0, 'the settle was refused after a publish from elsewhere'


def test_a_lane_shrinking_to_the_addressed_queue_cancels_what_it_stops_serving(broker, broker_channel, amqp_url):
    """`None` means *the queue I address*, and a lane can arrive at that by shrinking.

    The subscriptions of the queues it used to serve are still registered then, and a take that
    ignored them would leave those queues consumed into an inbox nothing drains for that queue,
    with every message they deliver held unacknowledged until the channel closes.
    """
    beside = f'{AMQP_QUEUE}-leaving'
    broker_channel.queue_declare(queue=beside, durable=True)
    try:
        with override_settings(TELEGRAM_BOT_DEFAULTS=settings_for(amqp_url)):
            broker.publish([payload(1)])
            taken = broker.take(1.0, (AMQP_QUEUE, beside))
            assert taken is not None, 'the lane never delivered'
            broker.ack(taken.handle)
            assert broker._mine.subscribed == (AMQP_QUEUE, beside)

            # the lane shrinks to the queue this broker addresses, which `Delivery` says as None
            assert broker.take(0.2) is None

            assert broker._mine.subscribed in ((), (AMQP_QUEUE,)), broker._mine.subscribed
            assert beside not in broker._mine.tags, 'a queue this lane stopped serving is still consumed'
    finally:
        broker_channel.queue_delete(queue=beside)


class _Unanswering:
    """A channel that takes a publish and never answers it -- what a broker under load looks like.

    Here rather than against the server because neither of the cases below can be arranged on a
    healthy RabbitMQ: it always answers, and it does not close a channel on request mid-wait.
    """

    def __init__(self):
        """Open, and holding the callbacks the channel under test registers."""
        self.is_open = True
        self.confirm = None

    def close(self, timeout=None):
        """Close, which is what retiring the channel asks of it."""
        self.is_open = False

    def add_on_return_callback(self, callback):
        """Accept the return listener and never call it."""

    def confirm_delivery(self, callback, timeout=None):
        """Keep the confirm listener, so a case can answer through it."""
        self.confirm = callback

    def basic_publish(self, *_message, on_publish, **_flags):
        """Hand the publish tag 1, as the transport would, and send nothing anywhere."""
        on_publish(1)


def _ack(tag, *, multiple=False, nack=False):
    """A confirm frame as pika's worker thread hands it over."""
    from pika import spec

    method = (spec.Basic.Nack if nack else spec.Basic.Ack)(delivery_tag=tag, multiple=multiple)
    return type('Frame', (), {'method': method})()


def test_a_publish_nobody_answers_gives_up_at_the_deadline():
    """`RABBITMQ_TIMEOUT` bounds the wait for a confirm, as `call_ceiling` says it does.

    The consumer's take is capped by that number and the shutdown join derived from it, so a
    publish that waited past it would describe a deadline the call did not carry.
    """
    from django_aiogram.broker.rabbitmq.client import ThreadChannel

    channel = ThreadChannel(_Unanswering(), deadline=0.2)
    started = time.monotonic()

    with pytest.raises(TimeoutError, match=r'0\.2 seconds'):
        channel.publish('q', b'x')

    assert time.monotonic() - started < 2, 'the wait ran far past its deadline'
    # retired, because the answer may still come: on a channel that went on being used, a late
    # return would be matched to the next publish and a late ack to nothing
    assert not channel.is_open, 'a channel whose publish went unanswered is still in use'


def test_a_channel_closing_under_the_wait_ends_it():
    """A channel that closed will never answer, so the publish is told now rather than later."""
    from pika.exceptions import ChannelWrongStateError

    from django_aiogram.broker.rabbitmq.client import ThreadChannel

    raw = _Unanswering()
    channel = ThreadChannel(raw, deadline=30)
    threading.Timer(0.1, setattr, (raw, 'is_open', False)).start()
    started = time.monotonic()

    with pytest.raises(ChannelWrongStateError):
        channel.publish('q', b'x')

    assert time.monotonic() - started < 5, 'the closed channel was waited on until the deadline'


def test_an_ack_for_several_tags_answers_every_one_of_them():
    """`multiple` acknowledges every tag up to the one named, and a return marks only its own.

    The broker returns an unroutable message ahead of its ack, so the return belongs to the oldest
    publish still waiting -- and only that one is a refusal when the ack covering all three comes.
    """
    from django_aiogram.broker.rabbitmq.client import ThreadChannel

    channel = ThreadChannel(_Unanswering(), deadline=1)
    channel._pending = {1: None, 2: None, 3: None, 4: None}

    channel._on_return()
    channel._on_confirm(_ack(3, multiple=True))
    channel._on_confirm(_ack(4, nack=True))

    assert channel._pending == {1: 'UnroutableError', 2: 'ack', 3: 'ack', 4: 'NackError'}, channel._pending


def test_any_call_that_runs_out_of_time_retires_the_channel():
    """A `GetOk`, `ConsumeOk` or `CancelOk` can arrive after its caller stopped waiting.

    On a channel that went on being used, a late `GetOk` is a delivery nobody holds a handle for
    and a late `ConsumeOk` a second consumer on the queue. So the timeout retires the channel, and
    the thread's next call opens one whose answers are its own.
    """
    from django_aiogram.broker.rabbitmq.client import ThreadChannel

    channel = ThreadChannel(_Unanswering(), deadline=1)

    def late(*_args, **_kwargs):
        raise TimeoutError

    with pytest.raises(TimeoutError):
        channel.call(late, 'q')

    assert not channel.is_open, 'a channel whose call went unanswered is still in use'


def test_a_take_hands_out_the_oldest_delivery_and_gives_back_the_rest_it_passed():
    """One pass from the front: the first delivery for a served queue, and the others it skipped.

    What is behind the one taken stays where it was, in order, so a backlog is drained in a
    pass rather than read and put back on every take. And nothing comes from a closed channel:
    RabbitMQ has requeued what it held, so handing out the copy here would deliver it twice.
    """
    from django_aiogram.broker.rabbitmq.client import ThreadChannel

    raw = _Unanswering()
    channel = ThreadChannel(raw, deadline=1)
    for entry in [('gone', 1, b'a'), ('q', 2, b'b'), ('q', 3, b'c'), ('gone', 4, b'd')]:
        channel._delivery_into(entry[0])(None, entry[1], None, entry[2])

    found, skipped = channel.first_for(('q',))

    assert found == ('q', 2, b'b'), found
    assert skipped == [('gone', 1, b'a')], skipped
    assert list(channel._inbox) == [('q', 3, b'c'), ('gone', 4, b'd')], 'the rest moved'

    raw.is_open = False
    assert channel.first_for(('q',)) == (None, []), 'a closed channel handed out its requeued copy'
