from __future__ import annotations

import socket
import threading

import pytest

from kombu import Connection, Consumer, Exchange, Producer, Queue
from kombu.exceptions import MemoryVhostResetError

ISOLATE = {'isolate_vhost': True}


def isolated_connection(virtual_host='jobs', **transport_options):
    options = dict(ISOLATE)
    options.update(transport_options)
    return Connection(
        transport='memory',
        virtual_host=virtual_host,
        transport_options=options,
    )


@pytest.fixture
def reset_memory(zzz_reset_memory_transport_state):
    yield


class test_MemoryVhostIsolation:

    def test_option_must_be_boolean(self, reset_memory):
        for bad in ('yes', 1, 0, None):
            connection = isolated_connection('jobs', isolate_vhost=bad)
            with pytest.raises(ValueError):
                connection.connect()

    def test_false_and_omitted_keep_shared_behavior(self, reset_memory):
        plain = Connection(transport='memory')
        disabled = isolated_connection('jobs', isolate_vhost=False)
        enabled = isolated_connection('jobs')

        exchange = Exchange('iso-shared')
        queue = Queue('iso-shared-q', exchange=exchange, routing_key='k')

        with plain.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')

        # the disabled connection shares the legacy process-wide state
        with disabled.channel() as channel:
            assert queue(channel).get().payload == {'v': 1}

        # ... while the isolated connection sees nothing
        with enabled.channel() as channel:
            assert queue(channel).get() is None

    def test_default_virtual_host_is_slash(self, reset_memory):
        connection = Connection(
            transport='memory', transport_options=dict(ISOLATE))
        assert connection.virtual_host == '/'
        connection.connect()
        assert connection.transport.isolated_vhost == '/'

    @pytest.mark.parametrize('bad_host', [None, 1, b'jobs', ''])
    def test_invalid_virtual_host_raises_value_error(
            self, bad_host, reset_memory):
        connection = isolated_connection('jobs')
        connection.virtual_host = bad_host
        with pytest.raises(ValueError):
            connection.connect()

    def test_same_named_hosts_share_topology_and_messages(
            self, reset_memory):
        first = isolated_connection('jobs')
        second = isolated_connection('jobs')
        first.connect()
        second.connect()

        exchange = Exchange('iso-jobs')
        queue = Queue('iso-jobs-q', exchange=exchange, routing_key='k')
        with first.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')

        with second.channel() as channel:
            message = queue(channel).get()
            assert message.payload == {'v': 1}
            message.ack()
            assert queue(channel).get() is None

    def test_differently_named_hosts_are_isolated(self, reset_memory):
        jobs = isolated_connection('jobs')
        billing = isolated_connection('billing')

        exchange = Exchange('iso-split')
        queue = Queue('iso-split-q', exchange=exchange, routing_key='k')
        with jobs.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')

        with billing.channel() as channel:
            # neither the queue nor the message is visible
            assert queue(channel).get() is None
            Producer(channel).publish(
                {'v': 2}, exchange=exchange, routing_key='k')

        with jobs.channel() as channel:
            assert queue(channel).get().payload == {'v': 1}

    def test_virtual_host_name_is_case_sensitive(self, reset_memory):
        lower = isolated_connection('case')
        upper = isolated_connection('CASE')

        exchange = Exchange('iso-case')
        queue = Queue('iso-case-q', exchange=exchange, routing_key='k')
        with lower.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')

        with upper.channel() as channel:
            assert queue(channel).get() is None

    def test_fanout_is_scoped_to_virtual_host(self, reset_memory):
        jobs = isolated_connection('jobs')
        billing = isolated_connection('billing')

        fanout = Exchange('iso-fanout', type='fanout')
        queue = Queue('iso-fanout-q', exchange=fanout)
        with jobs.channel() as channel:
            Producer(channel).publish(
                {'v': 1}, exchange=fanout, declare=[queue])
            assert queue(channel).get().payload == {'v': 1}

        with billing.channel() as channel:
            assert queue(channel).get() is None

    def test_consume_and_drain_events_are_scoped_to_virtual_host(
            self, reset_memory):
        jobs = isolated_connection('jobs')
        billing = isolated_connection('billing')

        exchange = Exchange('iso-consume')
        queue = Queue('iso-consume-q', exchange=exchange, routing_key='k')
        jobs.connect()
        consumer = jobs.Consumer([queue], no_ack=True)
        received = []
        consumer.register_callback(lambda body, message: received.append(body))
        consumer.consume()

        with billing.channel() as channel:
            Producer(channel).publish(
                {'v': 'other'}, exchange=exchange, routing_key='k',
                declare=[queue])
        with jobs.channel() as channel:
            Producer(channel).publish(
                {'v': 'mine'}, exchange=exchange, routing_key='k',
                declare=[queue])

        jobs.drain_events(timeout=1)
        assert received == [{'v': 'mine'}]

    def test_queue_delete_and_purge_only_affect_own_host(
            self, reset_memory):
        jobs = isolated_connection('jobs')
        billing = isolated_connection('billing')

        exchange = Exchange('iso-delete')
        queue = Queue('iso-delete-q', exchange=exchange, routing_key='k')
        for connection in (jobs, billing):
            with connection.channel() as channel:
                queue(channel).declare()
                Producer(channel).publish(
                    {'v': 1}, exchange=exchange, routing_key='k')
                Producer(channel).publish(
                    {'v': 2}, exchange=exchange, routing_key='k')

        with jobs.channel() as channel:
            assert queue(channel).purge() == 2
            queue(channel).delete()

        with billing.channel() as channel:
            assert queue(channel).get().payload == {'v': 1}
            assert queue(channel).get().payload == {'v': 2}

    def test_requeue_stays_inside_virtual_host(self, reset_memory):
        jobs = isolated_connection('jobs')
        billing = isolated_connection('billing')

        exchange = Exchange('iso-requeue')
        queue = Queue('iso-requeue-q', exchange=exchange, routing_key='k')
        with jobs.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')
            message = queue(channel).get()
            assert message.payload == {'v': 1}
            message.requeue()
            assert queue(channel).get().payload == {'v': 1}

        with billing.channel() as channel:
            assert queue(channel).get() is None

    def test_closing_connection_preserves_host_state(self, reset_memory):
        connection = isolated_connection('persist')
        exchange = Exchange('iso-persist')
        queue = Queue('iso-persist-q', exchange=exchange, routing_key='k')
        with connection.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')
        connection.close()

        reopened = isolated_connection('persist')
        with reopened.channel() as channel:
            assert queue(channel).get().payload == {'v': 1}

    def test_clone_preserves_isolation_configuration(self, reset_memory):
        connection = isolated_connection('clone')
        connection.connect()
        cloned = connection.clone()

        assert cloned.transport_options == ISOLATE
        assert cloned.virtual_host == 'clone'
        cloned.connect()
        assert cloned.transport.isolated_vhost == 'clone'

        exchange = Exchange('iso-clone')
        queue = Queue('iso-clone-q', exchange=exchange, routing_key='k')
        with connection.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')
        with cloned.channel() as channel:
            assert queue(channel).get().payload == {'v': 1}


class test_ResetMemoryVhost:

    def test_only_isolated_memory_connections_may_reset(
            self, reset_memory):
        with pytest.raises(ValueError):
            Connection('amqp://').reset_memory_vhost()
        with pytest.raises(ValueError):
            Connection(transport='memory').reset_memory_vhost()
        with pytest.raises(ValueError):
            isolated_connection('jobs', isolate_vhost=False) \
                .reset_memory_vhost()

    def test_invalid_option_also_rejects_reset(self, reset_memory):
        connection = Connection(
            transport='memory',
            transport_options={'isolate_vhost': 'yes'},
        )
        with pytest.raises(ValueError):
            connection.reset_memory_vhost()

    def test_reset_before_connect_is_allowed(self, reset_memory):
        connection = isolated_connection('early')
        assert connection.reset_memory_vhost() is None
        # repeated resets before connecting are allowed as well
        assert connection.reset_memory_vhost() is None
        connection.connect()
        queue = Queue('early-q')
        with connection.channel() as channel:
            assert queue(channel).get() is None

    def test_reset_after_close_uses_registry_and_reconnect_works(
            self, reset_memory):
        connection = isolated_connection('closed')
        connection.connect()
        connection.close()
        assert connection._transport is None

        # the stale transport is gone, so the reset goes through the
        # process-wide registry without needing an open connection
        assert connection.reset_memory_vhost() is None
        connection.connect()
        with connection.channel() as channel:
            assert Queue('closed-q')(channel).get() is None

    def test_reset_clears_host_but_keeps_other_hosts(self, reset_memory):
        jobs = isolated_connection('jobs')
        billing = isolated_connection('billing')
        exchange = Exchange('reset-e')
        jobs_queue = Queue('reset-jobs-q', exchange=exchange, routing_key='k')
        billing_queue = Queue(
            'reset-billing-q', exchange=exchange, routing_key='k')

        with jobs.channel() as channel:
            jobs_queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')
        with billing.channel() as channel:
            billing_queue(channel).declare()
            Producer(channel).publish(
                {'v': 2}, exchange=exchange, routing_key='k')

        assert jobs.reset_memory_vhost() is None

        with billing.channel() as channel:
            assert billing_queue(channel).get().payload == {'v': 2}

        fresh = isolated_connection('jobs')
        fresh.connect()
        with fresh.channel() as channel:
            assert jobs_queue(channel).get() is None
            jobs_queue(channel).declare()
            Producer(channel).publish(
                {'v': 3}, exchange=exchange, routing_key='k')
            assert jobs_queue(channel).get().payload == {'v': 3}

    def test_stale_connection_raises_after_reset(self, reset_memory):
        connection = isolated_connection('stale')
        connection.connect()
        connection.reset_memory_vhost()

        with pytest.raises(MemoryVhostResetError):
            connection.connect()
        with pytest.raises(MemoryVhostResetError):
            connection.channel()
        with pytest.raises(MemoryVhostResetError):
            connection.drain_events(timeout=0)
        with pytest.raises(MemoryVhostResetError):
            connection.reset_memory_vhost()
        # the lazily-connecting connection property is guarded too
        with pytest.raises(MemoryVhostResetError):
            _ = connection.connection

    def test_stale_channel_operations_raise_after_reset(self, reset_memory):
        connection = isolated_connection('stale-chan')
        exchange = Exchange('stale-chan-e')
        queue = Queue('stale-chan-q', exchange=exchange, routing_key='k')
        other = Queue('stale-chan-other', exchange=exchange, routing_key='o')
        channel = connection.channel()
        queue(channel).declare()
        Producer(channel).publish(
            {'v': 1}, exchange=exchange, routing_key='k')
        message = queue(channel).get()

        consumer = Consumer(channel, [queue])
        consumer.consume()
        connection.reset_memory_vhost()

        with pytest.raises(MemoryVhostResetError):
            queue(channel).declare()
        with pytest.raises(MemoryVhostResetError):
            Producer(channel).publish(
                {'v': 2}, exchange=exchange, routing_key='k')
        with pytest.raises(MemoryVhostResetError):
            channel.basic_consume(
                queue=other.name, no_ack=True, callback=lambda m: None,
                consumer_tag='stale-tag')
        with pytest.raises(MemoryVhostResetError):
            queue(channel).get()
        with pytest.raises(MemoryVhostResetError):
            queue(channel).delete()
        with pytest.raises(MemoryVhostResetError):
            other(channel).purge()
        with pytest.raises(MemoryVhostResetError):
            channel.drain_events(timeout=0)

        with pytest.raises(MemoryVhostResetError):
            message.ack()
        with pytest.raises(MemoryVhostResetError):
            message.reject()
        with pytest.raises(MemoryVhostResetError):
            message.requeue()

    def test_closing_stale_connection_does_not_touch_new_state(
            self, reset_memory):
        connection = isolated_connection('stale-close')
        exchange = Exchange('stale-close-e')
        queue = Queue('stale-close-q', exchange=exchange, routing_key='k')
        channel = connection.channel()
        queue(channel).declare()
        Producer(channel).publish(
            {'v': 1}, exchange=exchange, routing_key='k')

        connection.reset_memory_vhost()
        connection.close()  # must not raise or write to the new host

        fresh = isolated_connection('stale-close')
        fresh.connect()
        with fresh.channel() as new_channel:
            assert queue(new_channel).get() is None
            queue(new_channel).declare()
            Producer(new_channel).publish(
                {'v': 2}, exchange=exchange, routing_key='k')

            # closing the old connection a second time stays harmless
            connection.close()
            assert queue(new_channel).get().payload == {'v': 2}

    def test_reconnect_after_close_joins_current_host(self, reset_memory):
        connection = isolated_connection('reconnect')
        exchange = Exchange('reconnect-e')
        queue = Queue('reconnect-q', exchange=exchange, routing_key='k')
        with connection.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')

        connection.reset_memory_vhost()
        connection.close()
        connection.connect()

        with connection.channel() as channel:
            assert queue(channel).get() is None
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 2}, exchange=exchange, routing_key='k')
            assert queue(channel).get().payload == {'v': 2}

    def test_reset_returns_while_consume_callback_is_blocked(
            self, reset_memory):
        connection = isolated_connection('blocked')
        exchange = Exchange('blocked-e', type='fanout')
        queue = Queue('blocked-q', exchange=exchange)
        channel = connection.channel()
        Producer(channel).publish({'v': 1}, exchange=exchange, declare=[queue])

        entered = threading.Event()
        release = threading.Event()

        def callback(body, message):
            entered.set()
            release.wait(5)

        consumer = connection.Consumer([queue], callbacks=[callback])
        consumer.consume()

        drained = threading.Thread(
            target=lambda: connection.drain_events(timeout=5))
        drained.start()
        assert entered.wait(5)

        resetter = isolated_connection('blocked')
        # the reset must complete even though the callback is still running
        assert resetter.reset_memory_vhost() is None

        release.set()
        drained.join(5)
        assert not drained.is_alive()

    def test_concurrent_connections_see_one_consistent_generation(
            self, reset_memory):
        start = threading.Event()
        errors = []

        def worker():
            start.wait(5)
            try:
                connection = isolated_connection('racing')
                connection.connect()
                exchange = Exchange('racing-e')
                queue = Queue(
                    'racing-q', exchange=exchange, routing_key='k')
                with connection.channel() as channel:
                    queue(channel).declare()
                    Producer(channel).publish(
                        {'v': 1}, exchange=exchange, routing_key='k')
                    # either the whole pre-reset state is visible ...
                    message = queue(channel).get()
                    assert message.payload == {'v': 1}
                    message.ack()
            except MemoryVhostResetError:
                # ... or the connection attached after the reset and is
                # consistently bound to the new generation; mixing both
                # states must never happen.
                connection.close()
            except BaseException as exc:  # pragma: no cover - failure path
                errors.append(exc)

        resetter = isolated_connection('racing')
        threads = [threading.Thread(target=worker) for _ in range(4)]
        for thread in threads:
            thread.start()
        start.set()
        # reset concurrently with the connecting workers
        resetter.reset_memory_vhost()
        for thread in threads:
            thread.join(10)
            assert not thread.is_alive()
        assert not errors

    def test_reset_does_not_affect_legacy_shared_state(
            self, reset_memory):
        legacy = Connection(transport='memory')
        exchange = Exchange('legacy-e')
        queue = Queue('legacy-q', exchange=exchange, routing_key='k')
        with legacy.channel() as channel:
            queue(channel).declare()
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')

        isolated_connection('other').reset_memory_vhost()

        with legacy.channel() as channel:
            assert queue(channel).get().payload == {'v': 1}

    def test_repeated_resets_keep_invalidating_old_connections(
            self, reset_memory):
        connection = isolated_connection('repeat')
        connection.connect()
        first_generation = connection.transport._vhost_generation

        isolated_connection('repeat').reset_memory_vhost()
        with pytest.raises(MemoryVhostResetError):
            connection.channel()

        isolated_connection('repeat').reset_memory_vhost()
        with pytest.raises(MemoryVhostResetError):
            connection.connect()

        connection.close()
        connection.connect()
        assert connection.transport._vhost_generation != first_generation

    def test_drain_events_without_consumers_times_out(self, reset_memory):
        connection = isolated_connection('timeout')
        connection.connect()
        with pytest.raises(socket.timeout):
            connection.drain_events(timeout=0.05)

    def test_in_flight_publish_cannot_touch_the_fresh_state(
            self, reset_memory, monkeypatch):
        from kombu.transport import memory

        connection = isolated_connection('raced')
        exchange = Exchange('raced-e')
        queue = Queue('raced-q', exchange=exchange, routing_key='k')
        channel = connection.channel()
        queue(channel).declare()

        publish_started = threading.Event()
        allow_publish = threading.Event()
        from queue import Queue as StdlibQueue
        original_put = StdlibQueue.put

        def blocking_put(self, item, *args, **kwargs):
            publish_started.set()
            allow_publish.wait(5)
            return original_put(self, item, *args, **kwargs)

        monkeypatch.setattr(StdlibQueue, 'put', blocking_put)

        def publish():
            Producer(channel).publish(
                {'v': 1}, exchange=exchange, routing_key='k')

        publisher = threading.Thread(target=publish)
        publisher.start()
        assert publish_started.wait(5)

        # The publish holds the virtual host lock, so the reset waits for
        # it to finish against the old generation instead of clearing the
        # state out from underneath it.
        reset_done = threading.Event()

        def reset():
            connection.reset_memory_vhost()
            reset_done.set()

        resetter = threading.Thread(target=reset)
        resetter.start()
        assert not reset_done.wait(0.2)

        allow_publish.set()
        publisher.join(5)
        assert not publisher.is_alive()
        resetter.join(5)
        assert reset_done.is_set()

        # Nothing from the pre-reset generation leaked into the new one.
        fresh = isolated_connection('raced')
        fresh.connect()
        with fresh.channel() as new_channel:
            assert queue(new_channel).get() is None

        # ... and the stale channel is consistently invalidated
        with pytest.raises(MemoryVhostResetError):
            queue(channel).get()
        assert memory._vhost_registry.get('raced').generation == 1

    def test_publish_started_after_reset_cannot_write_new_state(
            self, reset_memory, monkeypatch):
        connection = isolated_connection('raced-late')
        exchange = Exchange('raced-late-e')
        queue = Queue('raced-late-q', exchange=exchange, routing_key='k')
        channel = connection.channel()
        queue(channel).declare()

        about_to_publish = threading.Event()
        allow_publish = threading.Event()
        original_basic_publish = channel.basic_publish

        def stall_before_locking(*args, **kwargs):
            about_to_publish.set()
            allow_publish.wait(5)
            return original_basic_publish(*args, **kwargs)

        monkeypatch.setattr(
            channel, 'basic_publish', stall_before_locking)

        def publish():
            with pytest.raises(MemoryVhostResetError):
                Producer(channel).publish(
                    {'v': 1}, exchange=exchange, routing_key='k')

        publisher = threading.Thread(target=publish)
        publisher.start()
        assert about_to_publish.wait(5)

        # The publish has not touched any host state yet, so the reset
        # completes first and the publish must then fail instead of
        # writing into the freshly installed host state.
        connection.reset_memory_vhost()
        allow_publish.set()
        publisher.join(5)
        assert not publisher.is_alive()

        fresh = isolated_connection('raced-late')
        fresh.connect()
        with fresh.channel() as new_channel:
            assert queue(new_channel).get() is None
