"""The consumer thread must not touch the loop before the loop is running."""

import asyncio
import signal
import threading
from io import StringIO
from types import SimpleNamespace

import pytest
from django.core.management import CommandError, call_command
from django.test import override_settings

from django_aiogram import bot
from django_aiogram.broker.redis_list import RedisListBroker
from django_aiogram.config.enums import UpdateMode
from django_aiogram.management.commands.start_tgbot import Command


class DeliberateCeilingBroker(RedisListBroker):
    """A transport whose own deadline is nothing like `REDIS_TIMEOUT`.

    Named by dotted path from `BROKER`, so it has to live at module scope. Subclasses the list
    broker rather than `Broker` because that needs no driver the unit legs might not install —
    the point is only that `call_ceiling` answers something `REDIS_TIMEOUT` never would.
    """

    @property
    def call_ceiling(self) -> float:
        """Distinctive on purpose: 37 is not the default of any setting in this package."""
        return 37.0


class RecordingDelivery:
    # the two the command asks about before it starts anything
    crash_safe = True
    # named in the log line when a crash-safety probe could not reach Redis
    queue_key = 'TELEGRAM_BOT_MESSAGE'

    def __init__(self, events):
        self.events = events

    def reclaim(self):
        return True

    def start_thread(self):
        self.events.append('consumer-started')
        # is_alive too: the command warns about a consumer that outlived its join,
        # and a double that only answers join() hides that call from every test here
        return SimpleNamespace(join=lambda timeout=None: None, is_alive=lambda: False)

    def stop(self):
        self.events.append('stopped')

    def collect(self):
        # part of the contract since the command started settling the sends that
        # close() drains: without it a graceful stop left them in the in-flight list
        self.events.append('collected')


@override_settings(TELEGRAM_BOT_DEFAULTS={'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0'})
def test_consumer_starts_only_after_the_loop_is_running(monkeypatch):
    events = []
    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.get_delivery',
        lambda handler, route=None: RecordingDelivery(events),
    )

    def fake_polling():
        events.append('loop-running')
        # draining one iteration runs whatever call_soon queued
        bot.loop.run_until_complete(asyncio.sleep(0))

    monkeypatch.setattr(bot, 'start_polling', fake_polling)
    monkeypatch.setattr(bot, 'close', lambda: events.append('closed'))

    call_command('start_tgbot')

    assert events.index('loop-running') < events.index('consumer-started'), (
        f'consumer started before the loop was running: {events}'
    )
    assert 'stopped' in events


@override_settings(TELEGRAM_BOT_DEFAULTS={'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0'})
def test_shutdown_is_safe_when_the_consumer_never_started(monkeypatch):
    """Polling can fail before the loop runs the deferred start."""
    events = []
    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.get_delivery',
        lambda handler, route=None: RecordingDelivery(events),
    )

    def failing_polling():
        raise KeyboardInterrupt

    monkeypatch.setattr(bot, 'start_polling', failing_polling)
    monkeypatch.setattr(bot, 'close', lambda: events.append('closed'))

    call_command('start_tgbot')

    assert 'consumer-started' not in events
    # collected on this path too: a consumer that never started has nothing in flight,
    # and a teardown that settled only on the happy path is the one easiest to get wrong
    assert events == ['stopped', 'closed', 'collected']


@override_settings(TELEGRAM_BOT_DEFAULTS={'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0'})
def test_the_previous_sigterm_handler_is_restored(monkeypatch):
    """The command may run in-process; a left-behind handler turns a later
    SIGTERM into a stray KeyboardInterrupt somewhere else entirely."""

    def sentinel(signum, frame):
        pass

    previous = signal.signal(signal.SIGTERM, sentinel)
    try:
        monkeypatch.setattr(
            'django_aiogram.management.commands.start_tgbot.get_delivery',
            lambda handler, route=None: _NoDelivery(),
        )
        monkeypatch.setattr(bot, 'close', lambda: None)
        monkeypatch.setattr(bot, 'start_polling', lambda: None)

        call_command('start_tgbot')

        assert signal.getsignal(signal.SIGTERM) is sentinel
    finally:
        signal.signal(signal.SIGTERM, previous)


class _NoDelivery:
    def start_thread(self):
        return threading.Thread(target=lambda: None)

    def stop(self):
        pass

    def collect(self):
        pass


@pytest.mark.parametrize('mode', ['webhook', UpdateMode.WEBHOOK], ids=['the string', 'the enum member'])
def test_webhook_mode_consumes_without_calling_telegram(monkeypatch, mode):
    """Webhook mode: updates arrive over HTTP, but the queue still needs a worker.

    Both spellings, and the member is the point: `API.md` documents writing `UpdateMode.WEBHOOK`,
    and `str()` on a member gives its *name* since 3.11 -- so the command refused to start at all,
    quoting `'updatemode.webhook'`. Driving the command rather than the reader is what says the
    process does the right thing with it, which is what a page promises.
    """
    settings = {'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0', 'MODE': mode}
    events = []

    class Delivery:
        def start_thread(self):
            # the real one starts it, and handle() joins what it is given
            events.append('consumer-started')
            thread = threading.Thread(target=lambda: None)
            thread.start()
            return thread

        def stop(self):
            events.append('stopped')

        def collect(self):
            events.append('collected')

    handlers = []
    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.get_delivery',
        lambda handler, route=None: handlers.append(handler) or Delivery(),
    )
    monkeypatch.setattr(bot, 'close', lambda: events.append('closed'))
    monkeypatch.setattr(bot, 'start_polling', lambda: events.append('POLLED'))
    release = threading.Event()
    monkeypatch.setattr(Command, 'idle_event', release)

    out = StringIO()
    finished = threading.Event()
    failure = []

    def run():
        try:
            with override_settings(TELEGRAM_BOT_DEFAULTS=settings):
                call_command('start_tgbot', stdout=out)
        except Exception as error:  # reported below, where the assertion can name it
            failure.append(error)
        finished.set()

    threading.Thread(target=run, daemon=True).start()
    assert not finished.wait(0.4), f'it returned instead of consuming: {failure}'
    release.set()
    assert finished.wait(5)

    # captured rather than raised on its own thread, so it has to be looked at: a `call_command`
    # that failed during shutdown would otherwise leave every assertion below still true
    assert not failure, failure
    assert handlers == [bot.send_raw], 'the consumer was given the wrong handler'
    assert 'POLLED' not in events, 'it polled Telegram in webhook mode'
    # `collected` last, and after `closed`: close() is what drains the in-flight sends,
    # so collecting before it would settle nothing and leave them to be redelivered
    assert events == ['consumer-started', 'stopped', 'closed', 'collected'], events
    assert 'Updates arrive by webhook.' in out.getvalue()
    assert 'Consuming the queue' in out.getvalue()


@override_settings(TELEGRAM_BOT_DEFAULTS={'ENABLED': False, 'EVENT_LOG': True})
def test_a_disabled_container_idling_still_unwinds_like_the_enabled_path(monkeypatch):
    """`--idle` keeps a switched-off container alive; it must still exit cleanly.

    Two things the enabled path does and this one used to skip. The SIGTERM handler, so
    `docker stop` unwinds through `KeyboardInterrupt` and the container exits 0 rather
    than 143 — a container idling on purpose looked like one that crashed. And
    `recorder.stop()`, because a disabled process with the log on still has a writer
    thread holding a database connection.

    Run on the main thread deliberately: `signal.signal` refuses any other, so the
    restore this asserts is unreachable from the helper below, which runs in a thread.
    """
    stopped = []
    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.recorder',
        SimpleNamespace(stop=lambda: stopped.append('stopped')),
    )
    released = threading.Event()
    released.set()  # so the wait returns at once and the finally runs here
    monkeypatch.setattr(Command, 'idle_event', released)
    before = signal.getsignal(signal.SIGTERM)
    # the installs are recorded, because comparing the handler afterward proves nothing on
    # its own: it also matches when nothing was ever installed, which is the state a
    # container idling without a handler is in — `docker stop` kills it and it exits 143
    installed = []
    real_signal = signal.signal

    def recording_signal(number, handler):
        installed.append(handler)
        return real_signal(number, handler)

    monkeypatch.setattr(signal, 'signal', recording_signal)

    out = StringIO()
    call_command('start_tgbot', idle=True, stdout=out)

    assert stopped == ['stopped'], 'the writer thread was left holding a connection'
    assert len(installed) == 2, f'expected an install and a restore, got {installed}'
    with pytest.raises(KeyboardInterrupt):
        # what SIGTERM does once the handler is in place, which is how the enabled path
        # unwinds through the same route a Ctrl-C takes
        installed[0](signal.SIGTERM, None)
    assert installed[-1] is before, 'the handler it replaced was not the one put back'
    assert signal.getsignal(signal.SIGTERM) is before, 'a later SIGTERM would hit our handler'
    assert 'Idling' in out.getvalue()


@override_settings(TELEGRAM_BOT_DEFAULTS={'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0', 'MODE': 'webhook'})
def test_an_ephemeral_worker_name_is_warned_about_where_the_process_is_known(monkeypatch, caplog):
    """The check can only inform; here, being the consumer is known, so it warns.

    A name that changes when the container is replaced strands whatever the old one was
    sending, and this is the process that owns that list. Said before the thread exists,
    so an operator reading the first lines of the log sees it.
    """
    monkeypatch.setattr('django_aiogram.config.checks.transport.socket.gethostname', lambda: 'ba333cb79e00')
    monkeypatch.delenv('HOSTNAME', raising=False)

    with caplog.at_level('WARNING', logger='django_aiogram'):
        printed, _ = run_start_command(mode='webhook')

    assert 'WORKER_NAME' in printed, 'the operator was told nothing'
    warnings = [record for record in caplog.records if 'will not survive' in record.getMessage()]
    assert len(warnings) == 1, f'said it {len(warnings)} times'
    assert warnings[0].tg_worker == 'ba333cb79e00', 'the line has to name the worker it is about'


def run_start_command(**options):
    """Run the command with a consumer that records and an idle release."""
    events = []

    class Delivery:
        def start_thread(self):
            events.append('consumer-started')
            thread = threading.Thread(target=lambda: None)
            thread.start()
            return thread

        def stop(self):
            events.append('stopped')

        def collect(self):
            events.append('collected')

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            'django_aiogram.management.commands.start_tgbot.get_delivery',
            lambda handler, route=None: Delivery(),
        )
        patch.setattr(bot, 'close', lambda: None)
        patch.setattr(bot, 'start_polling', lambda: events.append('polled'))
        release = threading.Event()
        patch.setattr(Command, 'idle_event', release)

        out = StringIO()
        finished = threading.Event()

        def run():
            call_command('start_tgbot', stdout=out, **options)
            finished.set()

        threading.Thread(target=run, daemon=True).start()
        if options.get('mode') == 'webhook':
            assert not finished.wait(0.3)
            release.set()
        assert finished.wait(5)

    return out.getvalue(), events


@override_settings(TELEGRAM_BOT_DEFAULTS={'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0', 'MODE': 'polling'})
def test_asking_for_webhook_mode_against_a_polling_setting_warns():
    """The view reads the setting, so this process would consume updates nobody
    is serving."""
    printed, events = run_start_command(mode='webhook')

    assert 'Updates arrive by webhook.' in printed
    assert 'disagrees' in printed
    assert 'refuses updates' in printed
    assert 'polled' not in events


@override_settings(
    TELEGRAM_BOT_DEFAULTS={
        'TOKEN': '42:x',
        'REDIS_URL': 'redis://localhost:6379/0',
        'MODE': 'webhook',
        'WEBHOOK_URL': 'https://example.test/tg/',
        'WEBHOOK_SECRET': 'x' * 16,
    }
)
def test_asking_for_polling_against_a_webhook_setting_warns():
    printed, events = run_start_command(mode='polling')

    assert 'Updates arrive by polling.' in printed
    assert 'disagrees' in printed
    assert 'getUpdates fails' in printed
    assert 'polled' in events, 'it did not poll despite being asked to'


@override_settings(TELEGRAM_BOT_DEFAULTS={'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0', 'MODE': 'polling'})
def test_no_warning_when_the_flag_agrees_with_the_setting():
    printed, events = run_start_command(mode='polling')

    assert 'disagrees' not in printed
    assert 'polled' in events


@override_settings(
    TELEGRAM_BOT_DEFAULTS={
        'TOKEN': '42:x',
        'REDIS_URL': 'redis://localhost:6379/0',
        'REDIS_TIMEOUT': 10,
        'BROKER': 'tests.test_start_command.DeliberateCeilingBroker',
    }
)
def test_the_consumer_join_is_derived_from_the_transports_own_deadline(monkeypatch):
    """The join has to bound the thread it joins, so it comes from that transport's deadline.

    `BLPOP_TIMEOUT + 1` was six seconds against a worst case of ten, and the fix for that read
    `REDIS_TIMEOUT` — which three of the four transports never read. A consumer could then be
    inside a call the join had already given up on, and the worker that came back would
    acknowledge a message `close()` had already refused.

    The broker here answers **37** where `REDIS_TIMEOUT` is 10, which is the whole reason this
    case can fail: every shipped transport defaults its own timeout to 10, so an assertion made
    on the defaults passes under either design and proves nothing. That is how the defect
    survived — the arithmetic was wrong and every number it produced was right.
    """
    joined = []

    class SlowDelivery(RecordingDelivery):
        def start_thread(self):
            self.events.append('consumer-started')
            return SimpleNamespace(join=lambda timeout=None: joined.append(timeout), is_alive=lambda: False)

    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.get_delivery',
        lambda handler, route=None: SlowDelivery([]),
    )
    monkeypatch.setattr(bot, 'start_polling', lambda: bot.loop.run_until_complete(asyncio.sleep(0)))
    monkeypatch.setattr(bot, 'close', lambda: None)

    call_command('start_tgbot')

    assert joined == [38], f'joined with {joined}, expected the transport ceiling of 37 plus one'


@override_settings(TELEGRAM_BOT_DEFAULTS={'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0'})
def test_a_consumer_that_outlives_its_join_is_reported(monkeypatch, caplog):
    """Silence there reads as a clean shutdown, and it is the opposite."""

    class StuckDelivery(RecordingDelivery):
        def start_thread(self):
            self.events.append('consumer-started')
            return SimpleNamespace(join=lambda timeout=None: None, is_alive=lambda: True)

    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.get_delivery',
        lambda handler, route=None: StuckDelivery([]),
    )
    monkeypatch.setattr(bot, 'start_polling', lambda: bot.loop.run_until_complete(asyncio.sleep(0)))
    monkeypatch.setattr(bot, 'close', lambda: None)

    with caplog.at_level('WARNING', logger='django_aiogram'):
        call_command('start_tgbot')

    assert 'the delivery consumer did not stop in time' in caplog.text
    # the field, not just the sentence: Logging.md documents it, and the message
    # alone passes with `extra` deleted
    warning = next(r for r in caplog.records if 'did not stop in time' in r.message)
    assert warning.tg_timeout == 11


@override_settings(
    TELEGRAM_BOT_DEFAULTS={
        'TOKEN': '42:x',
        'REDIS_URL': 'redis://localhost:6379/0',
        'REQUIRE_CRASH_SAFE': True,
    }
)
def test_a_server_without_lmove_is_refused_when_crash_safety_is_required(monkeypatch):
    """Probed before the thread starts on purpose: `run()` is a daemon thread, so
    a SystemExit raised there kills only that thread and leaves the process
    polling updates with a dead consumer."""

    class OldServer(RecordingDelivery):
        def reclaim(self):
            self.crash_safe = False
            return True

    started = []
    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.get_delivery',
        lambda handler, route=None: OldServer(started),
    )
    # recorded too: asserting only on the consumer would let the probe move after
    # start_polling and still pass, and a process polling updates with nothing
    # draining the queue is the shape this refusal exists to prevent
    monkeypatch.setattr(bot, 'start_polling', lambda: started.append('polling-started'))
    monkeypatch.setattr(bot, 'close', lambda: None)

    with pytest.raises(CommandError, match='LMOVE'):
        call_command('start_tgbot')

    assert 'polling-started' not in started, f'the refusal came too late: {started}'
    assert 'consumer-started' not in started, f'the consumer ran anyway: {started}'
    # and the consumer the probe refused is settled rather than dropped: `reclaim` had
    # already run, so what it took is in its in-flight list and only it can acknowledge that
    assert started == ['stopped', 'collected'], started


@override_settings(
    TELEGRAM_BOT_DEFAULTS={
        'TOKEN': '42:x',
        'REDIS_URL': 'redis://localhost:6379/0',
        'REQUIRE_CRASH_SAFE': True,
    }
)
def test_an_unreachable_redis_does_not_read_as_an_old_server(monkeypatch, caplog):
    """`reclaim()` returns False when it could not talk to Redis at all, with
    crash safety still intact. Refusing to start over that turns a blip into an
    outage."""

    events = []

    class Unreachable(RecordingDelivery):
        def reclaim(self):
            return False

    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.get_delivery',
        lambda handler, route=None: Unreachable(events),
    )

    def polled():
        events.append('polling-started')
        bot.loop.run_until_complete(asyncio.sleep(0))

    monkeypatch.setattr(bot, 'start_polling', polled)
    monkeypatch.setattr(bot, 'close', lambda: None)

    with caplog.at_level('WARNING', logger='django_aiogram'):
        call_command('start_tgbot')

    # not merely "it did not raise": a command that returned early over the failed
    # probe would satisfy that while starting neither the consumer nor polling
    assert 'consumer-started' in events, events
    assert 'polling-started' in events, events
    # and the operator is told the guarantee went unproven rather than passed
    assert 'could not verify crash-safe delivery' in caplog.text


@override_settings(TELEGRAM_BOT_DEFAULTS={'TOKEN': '42:x', 'REDIS_URL': 'redis://localhost:6379/0', 'MODE': 'webhook'})
def test_the_consumer_is_not_started_by_the_shutdown_itself(monkeypatch, caplog):
    """The consumer start is deferred onto the loop, and `close()` runs one turn.

    So a callback still queued when the command reaches its `finally` would start
    the consumer *after* `delivery.stop()` and after the joins — a thread nobody
    waits for, doing Redis work, whose first act is `reclaim()`. It happens
    whenever the loop never got a turn: an immediate SIGTERM is enough.
    """
    events = []
    monkeypatch.setattr(
        'django_aiogram.management.commands.start_tgbot.get_delivery',
        lambda handler, route=None: RecordingDelivery(events),
    )
    # the loop never runs, so the queued start is still queued in the finally
    monkeypatch.setattr(Command, '_idle_on_the_loop', lambda self: None)

    with caplog.at_level('INFO', logger='django_aiogram'):
        call_command('start_tgbot')

    assert 'stopped' in events, events
    # stated rather than guarded: `if 'consumer-started' in events` skipped the check when it
    # was absent, and when it was present the callback had already run before `stop()`, which
    # is the passing case — so neither branch could fail
    assert 'consumer-started' not in events, f'the shutdown started a consumer: {events}'
    assert 'not starting the consumer' in caplog.text


def test_starting_the_bot_asks_for_no_url_check(monkeypatch):
    """The `urls` checks resolve ROOT_URLCONF, which in a project is its whole HTTP layer (#184).

    What the command asked for, not what ran: this suite configures no ROOT_URLCONF, so the URL
    checks are a no-op here whatever is asked, and a case watching them would pass either way.
    """
    asked: list[object] = []

    def spy(**kwargs):
        asked.append(kwargs.get('tags'))
        return []

    monkeypatch.setattr('django.core.checks.run_checks', spy)
    monkeypatch.setattr(Command, 'handle', lambda self, *args, **options: None)

    # skip_checks=False, because call_command skips them by default and this case is about them.
    call_command('start_tgbot', skip_checks=False)

    assert asked, 'the command ran no checks at all'
    assert asked[0] is not None, 'the command asked for every check, URL configuration included'
    assert 'urls' not in asked[0]


def test_the_bot_asks_for_every_check_the_registry_has_but_the_url_ones(monkeypatch):
    """Read from the registry, so a tag this package or a project's own adds is run, not skipped."""
    from django.core.checks.registry import registry

    registered = set(registry.tags_available())

    # Without this the comparison holds for a registry that has no `urls` tag at all, and nothing
    # would be excluded.
    assert 'urls' in registered
    assert set(Command.requires_system_checks) == registered - {'urls'}
