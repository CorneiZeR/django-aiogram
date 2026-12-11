# RabbitMQ

A broker that tracks its own consumers, which removes more operational work than any other
choice here. An unacknowledged message returns to the queue when the channel holding it drops,
and a dying worker drops its channel by dying.

```python
TELEGRAM_BOT_DEFAULTS = {
    'BROKER': 'django_aiogram.broker.rabbitmq.RabbitMQBroker',
    'RABBITMQ_URL': 'amqp://user:pass@localhost:5672/',
    'RABBITMQ_QUEUE': 'telegram-bot',
}
```

`pip install django-aiogram[rabbitmq]`, which brings `pika`.

| Setting | Default | What it is |
| --- | --- | --- |
| `RABBITMQ_URL` | **required** | the AMQP URL. No default: `guest@localhost` is a credential, not a default |
| `RABBITMQ_QUEUE` | **required** | the queue, declared durable on first use |
| `RABBITMQ_PREFETCH` | `0` | how many unacknowledged messages one consumer may hold; `0` is unlimited |
| `RABBITMQ_TIMEOUT` | `10` | the deadline on a call to the broker |

## What it guarantees

**At-least-once, and the broker is what makes it true** rather than anything in this package.
There is no in-flight list, `reclaim()` has nothing to do and says so by answering nothing at
all, `manage.py tgbot_reclaim` refuses, and `I001` stays quiet. A worker's name buys nothing.

A publish is **persistent, mandatory and confirmed**: it is marked for disk, a message no queue
will take raises rather than vanishing into an exchange, and the broker has answered before the
call returns. What the confirm promises is that the broker has taken responsibility — for a
persistent message on a durable queue that normally means it is on disk, but the protocol allows
the confirm once the message has been handled, so it is not a strict fsync barrier. Most of the
cost below is that disk work all the same: the same confirmed publish is 195 to 208
microseconds with persistence off, against 389 to 414 with it in the same paired run.

The confirm is waited for with `RABBITMQ_TIMEOUT` as the deadline: a broker that has not answered
by then is a `TimeoutError`, and a channel that closes under the wait is pika's own error. In
either case the broker may or may not hold the message, which is what any unconfirmed publish
means.

**A call that runs out of time retires the thread's channel.** The timeout ends the wait, not the
broker's work, and an answer that arrives later — a confirm, a delivery from `basic_get`, a
consumer registered — would be read on a channel still in use as the answer to something else. So
the next call opens a new channel, and RabbitMQ requeues what the retired one held.

A refusal is a real nack — `basic_nack` with requeue — rather than a documented no-op, so a
message this worker will not take goes back for another to try.

## A connection per URL, a channel per thread

The transport is built on pika's thread-safe `Connection` (pika 1.5 and newer), which runs the
socket on an I/O thread of its own and takes calls from any thread. So a process holds **one**
connection for each `RABBITMQ_URL` it talks to, and each thread that publishes or consumes opens
a channel on the one its settings name. Two bots on two brokers are two connections, and neither
closes the other. The awaiting half
of the API borrows a thread rather than opening an async client — there is no `aio-pika` here,
and `bot.aclose()` has nothing to close.

A channel per thread rather than one for the process, because a delivery tag and a publisher
confirm both count on one channel: a thread that waits for the confirm of its own publish, on a
channel nobody else publishes on, can match the answer to the message without guessing. A
thread's channel is closed when the thread ends, so a pool of worker threads that comes and goes
does not leave channels open on the connection. A settings change closes the connections, and
with them every thread's channel; each thread opens a new one on its next call.

Until 5.4 the transport sat on `BlockingConnection`, which belonged to the thread that opened it
and needed a connection per thread. pika 1.5 deprecated it, and pika 2.0 removes it.

The driver choice was measured rather than assumed. Held to the same guarantee, `pika` on its own
synchronous face costs 329 to 393 microseconds confirmed; reaching it from a coroutine costs 76 to
83 unconfirmed. The alternative — an async driver reached from a synchronous caller, which is what
a Django view is — costs 118 to 127. Reaching a *thread* from a coroutine is about two thirds of
the price of reaching a *loop* from a synchronous caller, so `pika` wins on the face this
package's traffic actually uses and on the rare one too.

## What it costs

The dearest of the four, and the persistence is about half of it: the same publish is 195 to 208
microseconds without it, against 389 to 414 with in the same paired run, and 329 to 393 across
the five runs the table records. What that buys is the broker taking
responsibility for a message marked for disk before the caller is told it was accepted — see
the guarantee above for why that is not the same as an fsync barrier. Against a Redis list
publish on the same laptop — 120 to 147 microseconds — it is a few multiples, and both numbers
come from a container rather than a native server, which is the reason to quote the divisor
rather than the multiple.

`scripts/measurements/amqp_driver_choice.py` re-takes all of it.

## Several queues on one channel

A container serving twenty client queues holds **one** connection here — for the queues that
share a lane, which is those whose settings agree on everything but the queue name; two queues
on different URLs are two connections, as they must be. The consumer opens a `basic_consume`
per queue on the channel it already has, and pika's worker thread files each delivery in that
channel's inbox, where the consumer's read waits for it. A queue with a backlog cannot starve a
quiet one of the read, because the server pushes from all of them into the same channel. Each
message says which queue it came off, and the in-flight budget stays per queue.

**Which queues is not part of the channel's identity**, and that is deliberate: a set that
moved would replace the channel, closing it requeues every delivery it still holds, and a send
that finished across the change would be acknowledged against a channel that is gone — the
message going out twice. The queues are declared on whichever channel the thread has, and a
queue that arrives or leaves is one `basic_consume` or one `basic_cancel`.

## What bounds a read

`BLPOP_TIMEOUT` is what the consumer asks for, and `RABBITMQ_TIMEOUT` caps it together with
`HEARTBEAT_INTERVAL` — the smaller wins, a whole second inside the deadline so a read returns before
it fires. The deadline is floored first, since this one accepts fractions: at `2.6` the cap is 1
rather than 1.6. `W004` reports a `BLPOP_TIMEOUT` above that cap and names whichever bound it, and `E047`
refuses a `RABBITMQ_TIMEOUT` that is not a positive finite number — one reader, so the number
bounding the channel and the number the cap is computed from cannot be two different numbers.

Until 4.0 the transport term was `REDIS_TIMEOUT` whichever broker was configured, so this
deployment's poll was bounded by a setting it never reads, and the hint named it. The setting keeps
its name — a queued message is still a queued message — and the deadline it is measured against is
now this transport's.

## Where it shows through

- `RABBITMQ_PREFETCH` and `MAX_IN_FLIGHT` bound the same thing from two ends: the broker's
  window on unacknowledged deliveries, and this consumer's on outstanding sends. Setting only
  the second leaves the broker willing to hand over more than the worker will hold.
- **With the unlimited default, a backlog is held in the worker's memory.** pika's I/O thread
  reads the socket whether or not the consumer is taking, so a queue of a hundred thousand
  messages arrives in the channel's inbox as fast as the broker sends it — where, before 5.4, the
  socket's buffers filled and the broker waited. Nothing is lost by it, since every one of them
  is unacknowledged and goes back to the queue if the worker dies, but it is memory. A deployment
  that expects deep backlogs sets `RABBITMQ_PREFETCH` to cap it: high enough to cover
  `MAX_IN_FLIGHT` and the messages held for bots at their budget, or the consumer stalls.
- `bot.inflight_depth()` answers from **this process's memory**. The broker does track
  unacknowledged deliveries — per *channel*, and a client sees its own — but asking about another
  channel's means the management HTTP API, which is a second way of talking to the broker for a
  number the contract defines as this worker's.
  So the reading is only meaningful inside the bot container; from a web process it is zero, and
  correctly so. Passing a **name at all** raises `WorkerDepthUnavailableError` rather than
  answering, this worker's own name included: the broker knows those deliveries as a channel's,
  not as a name's, so there is nothing for a name to match — and a zero there would read as
  "nothing is stranded". Nothing is, in fact — an unacknowledged message comes back
  when the channel drops, so it is already in `queue_depth()`, which has no such limitation.
- **What a payload may weigh** is `max_message_size` in the broker's configuration, which this
  package does not set. Large by default and larger than Kafka's, so the limit you meet first on
  this transport is usually the disk the persistence writes to rather than the size itself.
- The connection registry outlives the threads that owned its entries, which is a known
  rough edge rather than a designed one — a thread that exits without closing leaves its entry
  behind.
- A queue declared with different arguments elsewhere makes the declaration fail rather than
  adopting it, which is deliberate: silently using a queue shaped differently from the one this
  package expects is worse than refusing to start.
