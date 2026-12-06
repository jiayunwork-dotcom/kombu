from __future__ import annotations

import multiprocessing
import os
import tempfile
import time
from queue import Empty
from unittest.mock import call, patch

import pytest

import t.skip
from kombu import Connection, Consumer, Exchange, Producer, Queue
from kombu.transport.filesystem import DURABLE_ACK_MARKER


@t.skip.if_win32
class test_FilesystemTransport:

    def setup_method(self):
        self.channels = set()
        try:
            data_folder_in = tempfile.mkdtemp()
            data_folder_out = tempfile.mkdtemp()
        except Exception:
            pytest.skip('filesystem transport: cannot create tempfiles')
        self.c = Connection(transport='filesystem',
                            transport_options={
                                'data_folder_in': data_folder_in,
                                'data_folder_out': data_folder_out,
                            })
        self.channels.add(self.c.default_channel)
        self.p = Connection(transport='filesystem',
                            transport_options={
                                'data_folder_in': data_folder_out,
                                'data_folder_out': data_folder_in,
                            })
        self.channels.add(self.p.default_channel)
        self.e = Exchange('test_transport_filesystem')
        self.q = Queue('test_transport_filesystem',
                       exchange=self.e,
                       routing_key='test_transport_filesystem')
        self.q2 = Queue('test_transport_filesystem2',
                        exchange=self.e,
                        routing_key='test_transport_filesystem2')

    def teardown_method(self):
        # make sure we don't attempt to restore messages at shutdown.
        for channel in self.channels:
            try:
                channel._qos._dirty.clear()
            except AttributeError:
                pass
            try:
                channel._qos._delivered.clear()
            except AttributeError:
                pass

    def _add_channel(self, channel):
        self.channels.add(channel)
        return channel

    def test_produce_consume_noack(self):
        producer = Producer(self._add_channel(self.p.channel()), self.e)
        consumer = Consumer(self._add_channel(self.c.channel()), self.q,
                            no_ack=True)

        for i in range(10):
            producer.publish({'foo': i},
                             routing_key='test_transport_filesystem')

        _received = []

        def callback(message_data, message):
            _received.append(message)

        consumer.register_callback(callback)
        consumer.consume()

        while 1:
            if len(_received) == 10:
                break
            self.c.drain_events()

        assert len(_received) == 10

    def test_produce_consume(self):
        producer_channel = self._add_channel(self.p.channel())
        consumer_channel = self._add_channel(self.c.channel())
        producer = Producer(producer_channel, self.e)
        consumer1 = Consumer(consumer_channel, self.q)
        consumer2 = Consumer(consumer_channel, self.q2)
        self.q2(consumer_channel).declare()

        for i in range(10):
            producer.publish({'foo': i},
                             routing_key='test_transport_filesystem')
        for i in range(10):
            producer.publish({'foo': i},
                             routing_key='test_transport_filesystem2')

        _received1 = []
        _received2 = []

        def callback1(message_data, message):
            _received1.append(message)
            message.ack()

        def callback2(message_data, message):
            _received2.append(message)
            message.ack()

        consumer1.register_callback(callback1)
        consumer2.register_callback(callback2)

        consumer1.consume()
        consumer2.consume()

        while 1:
            if len(_received1) + len(_received2) == 20:
                break
            self.c.drain_events()

        assert len(_received1) + len(_received2) == 20

        # compression
        producer.publish({'compressed': True},
                         routing_key='test_transport_filesystem',
                         compression='zlib')
        m = self.q(consumer_channel).get()
        assert m.payload == {'compressed': True}

        # queue.delete
        for i in range(10):
            producer.publish({'foo': i},
                             routing_key='test_transport_filesystem')
        assert self.q(consumer_channel).get()
        self.q(consumer_channel).delete()
        self.q(consumer_channel).declare()
        assert self.q(consumer_channel).get() is None

        # queue.purge
        for i in range(10):
            producer.publish({'foo': i},
                             routing_key='test_transport_filesystem2')
        assert self.q2(consumer_channel).get()
        self.q2(consumer_channel).purge()
        assert self.q2(consumer_channel).get() is None


@t.skip.if_win32
class test_FilesystemFanout:
    def setup_method(self):
        try:
            data_folder_in = tempfile.mkdtemp()
            data_folder_out = tempfile.mkdtemp()
            control_folder = tempfile.mkdtemp()
        except Exception:
            pytest.skip("filesystem transport: cannot create tempfiles")

        self.consumer_connection = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": data_folder_in,
                "data_folder_out": data_folder_out,
                "control_folder": control_folder,
            },
        )
        self.consume_channel = self.consumer_connection.channel()
        self.produce_connection = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": data_folder_out,
                "data_folder_out": data_folder_in,
                "control_folder": control_folder,
            },
        )
        self.producer_channel = self.produce_connection.channel()
        self.exchange = Exchange("filesystem_exchange_fanout", type="fanout")
        self.q1 = Queue("queue1", exchange=self.exchange)
        self.q2 = Queue("queue2", exchange=self.exchange)

    def teardown_method(self):
        # make sure we don't attempt to restore messages at shutdown.
        for channel in [self.producer_channel, self.consumer_connection]:
            try:
                channel._qos._dirty.clear()
            except AttributeError:
                pass
            try:
                channel._qos._delivered.clear()
            except AttributeError:
                pass

    def test_produce_consume(self):

        producer = Producer(self.producer_channel, self.exchange)
        consumer1 = Consumer(self.consume_channel, self.q1)
        consumer2 = Consumer(self.consume_channel, self.q2)
        self.q2(self.consume_channel).declare()

        for i in range(10):
            producer.publish({"foo": i})

        _received1 = []
        _received2 = []

        def callback1(message_data, message):
            _received1.append(message)
            message.ack()

        def callback2(message_data, message):
            _received2.append(message)
            message.ack()

        consumer1.register_callback(callback1)
        consumer2.register_callback(callback2)

        consumer1.consume()
        consumer2.consume()

        while 1:
            try:
                self.consume_channel.drain_events()
            except Empty:
                break

        assert len(_received1) + len(_received2) == 20

        # queue.delete
        for i in range(10):
            producer.publish({"foo": i})
        assert self.q1(self.consume_channel).get()
        self.q1(self.consume_channel).delete()
        self.q1(self.consume_channel).declare()
        assert self.q1(self.consume_channel).get() is None

        # queue.purge
        assert self.q2(self.consume_channel).get()
        self.q2(self.consume_channel).purge()
        assert self.q2(self.consume_channel).get() is None


@t.skip.if_win32
class test_FilesystemLock:
    def setup_method(self):
        try:
            data_folder_in = tempfile.mkdtemp()
            data_folder_out = tempfile.mkdtemp()
            control_folder = tempfile.mkdtemp()
        except Exception:
            pytest.skip("filesystem transport: cannot create tempfiles")

        self.consumer_connection = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": data_folder_in,
                "data_folder_out": data_folder_out,
                "control_folder": control_folder,
            },
        )
        self.consume_channel = self.consumer_connection.channel()
        self.produce_connection = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": data_folder_out,
                "data_folder_out": data_folder_in,
                "control_folder": control_folder,
            },
        )
        self.producer_channel = self.produce_connection.channel()
        self.exchange = Exchange("filesystem_exchange_lock", type="fanout")
        self.q = Queue("queue1", exchange=self.exchange)

    def teardown_method(self):
        # make sure we don't attempt to restore messages at shutdown.
        for channel in [self.producer_channel, self.consumer_connection]:
            try:
                channel._qos._dirty.clear()
            except AttributeError:
                pass
            try:
                channel._qos._delivered.clear()
            except AttributeError:
                pass

    def test_lock_during_process(self):
        pytest.importorskip('fcntl')
        from fcntl import LOCK_EX, LOCK_SH

        producer = Producer(self.producer_channel, self.exchange)

        with patch("kombu.transport.filesystem.lock") as lock_m, patch(
            "kombu.transport.filesystem.unlock"
        ) as unlock_m:
            Consumer(self.consume_channel, self.q)
            assert unlock_m.call_count == 1
            lock_m.assert_called_once_with(unlock_m.call_args[0][0], LOCK_EX)

        self.q(self.consume_channel).declare()
        with patch("kombu.transport.filesystem.lock") as lock_m, patch(
            "kombu.transport.filesystem.unlock"
        ) as unlock_m:
            producer.publish({"foo": 1})
            assert unlock_m.call_count == 2
            assert lock_m.call_count == 2
            exchange_file_obj = unlock_m.call_args_list[0][0][0]
            msg_file_obj = unlock_m.call_args_list[1][0][0]
            assert lock_m.call_args_list == [call(exchange_file_obj, LOCK_SH),
                                             call(msg_file_obj, LOCK_EX)]


def _crash_after_claim(folder_in, folder_out, control_folder, ready):
    """Claim one message in a separate process, then die without settling."""
    conn = Connection(transport='filesystem', transport_options={
        'data_folder_in': folder_in,
        'data_folder_out': folder_out,
        'control_folder': control_folder,
        'durable_ack': True,
    })
    conn.connect()
    channel = conn.channel()
    message = channel.basic_get('durable_q', no_ack=False)
    if message is None:
        ready.set()
        os._exit(2)
    ready.set()
    # hard exit without closing the channel: the OS must release the lock
    os._exit(0)


def _blocking_consumer(folder_in, folder_out, control_folder, ready):
    conn = Connection(transport='filesystem', transport_options={
        'data_folder_in': folder_in,
        'data_folder_out': folder_out,
        'control_folder': control_folder,
        'durable_ack': True,
    })
    conn.connect()
    channel = conn.channel()

    def callback(body, message):
        ready.set()
        time.sleep(60)

    consumer = Consumer(channel,
                        [Queue('durable_q', routing_key='durable_q')],
                        no_ack=False, callbacks=[callback])
    consumer.consume()
    conn.drain_events()


@t.skip.if_win32
class test_FilesystemDurableAck:

    def setup_method(self):
        try:
            self.data_folder_in = tempfile.mkdtemp()
            self.data_folder_out = tempfile.mkdtemp()
            self.control_folder = tempfile.mkdtemp()
        except Exception:
            pytest.skip('filesystem transport: cannot create tempfiles')
        self.queue = Queue('durable_q', routing_key='durable_q')

    def _connection(self, swap=False, **extra_options):
        if swap:
            folder_in, folder_out = self.data_folder_out, self.data_folder_in
        else:
            folder_in, folder_out = self.data_folder_in, self.data_folder_out
        options = {
            'data_folder_in': folder_in,
            'data_folder_out': folder_out,
            'control_folder': self.control_folder,
        }
        options.update(extra_options)
        connection = Connection(transport='filesystem',
                                transport_options=options)
        connection.connect()
        return connection

    def _produce(self, count):
        producer = Producer(self._connection(swap=True,
                                             durable_ack=True).channel())
        for i in range(count):
            producer.publish(
                {'n': i},
                declare=[self.queue],
                routing_key='durable_q',
                headers={'x-header': f'h{i}'},
                correlation_id=f'cid-{i}',
            )

    def _message_files(self):
        return [name for name in os.listdir(self.data_folder_in)
                if name.endswith('.msg')]

    def test_invalid_non_boolean_value_raises_on_connect(self):
        connection = Connection(
            transport='filesystem',
            transport_options={
                'data_folder_in': self.data_folder_in,
                'data_folder_out': self.data_folder_out,
                'control_folder': self.control_folder,
                'durable_ack': 'true',
            },
        )
        with pytest.raises(ValueError, match='durable_ack'):
            connection.connect()

    def test_durable_ack_with_store_processed_raises_on_connect(self):
        connection = Connection(
            transport='filesystem',
            transport_options={
                'data_folder_in': self.data_folder_in,
                'data_folder_out': self.data_folder_out,
                'control_folder': self.control_folder,
                'durable_ack': True,
                'store_processed': True,
            },
        )
        with pytest.raises(ValueError, match='store_processed'):
            connection.connect()

    def test_marker_enables_mode_for_every_connection_on_directory(self):
        connection = self._connection(durable_ack=True)
        assert os.path.exists(
            os.path.join(self.data_folder_in, DURABLE_ACK_MARKER))
        assert os.path.exists(
            os.path.join(self.data_folder_out, DURABLE_ACK_MARKER))
        assert connection.transport.durable_ack is True

        # option omitted
        implicit = self._connection()
        assert implicit.transport.durable_ack is True
        assert implicit.default_channel.durable_ack is True

        # explicit False cannot switch a marked directory back
        explicit_false = self._connection(durable_ack=False)
        assert explicit_false.transport.durable_ack is True

    def test_omitted_option_keeps_legacy_behavior(self):
        connection = self._connection()
        assert connection.transport.durable_ack is False
        assert connection.default_channel.durable_ack is False

    def test_claim_keeps_original_file_until_settled(self):
        self._produce(1)
        channel = self._connection().channel()
        message = channel.basic_get('durable_q', no_ack=False)
        assert message is not None
        assert len(self._message_files()) == 1
        message.ack()
        assert self._message_files() == []

    def test_consumer_and_basic_get_deliver_full_message(self):
        self._produce(1)
        channel = self._connection().channel()
        message = channel.basic_get('durable_q', no_ack=False)
        assert message.payload == {'n': 0}
        assert message.headers == {'x-header': 'h0'}
        assert message.properties['correlation_id'] == 'cid-0'
        message.ack()

        received = []
        self._produce(1)
        consumer = Consumer(channel, [self.queue], no_ack=False,
                            callbacks=[lambda body, msg: received.append(msg)])
        consumer.consume()
        channel.drain_events(timeout=5)
        assert received and received[0].payload == {'n': 0}
        received[0].ack()

    def test_active_claim_cannot_be_taken_by_another_connection(self):
        self._produce(2)
        first = self._connection().channel()
        claimed = first.basic_get('durable_q', no_ack=False)
        assert claimed.payload == {'n': 0}

        second = self._connection().channel()
        other = second.basic_get('durable_q', no_ack=False)
        assert other.payload == {'n': 1}
        # the first delivery is not available while claimed
        assert second.basic_get('durable_q') is None
        claimed.ack()
        other.ack()

    def test_ack_and_reject_without_requeue_remove_delivery(self):
        self._produce(2)
        channel = self._connection().channel()
        channel.basic_get('durable_q', no_ack=False).ack()
        channel.basic_get('durable_q',
                          no_ack=False).reject(requeue=False)
        assert channel.basic_get('durable_q') is None
        assert self._message_files() == []

    def test_requeue_keeps_body_headers_properties_changes_tag(self):
        self._produce(1)
        channel = self._connection().channel()
        message = channel.basic_get('durable_q', no_ack=False)
        old_tag = message.delivery_tag
        message.requeue()

        redelivered = channel.basic_get('durable_q', no_ack=False)
        assert redelivered is not None
        assert redelivered.payload == {'n': 0}
        assert redelivered.headers == {'x-header': 'h0'}
        assert redelivered.properties['correlation_id'] == 'cid-0'
        assert redelivered.delivery_tag != old_tag
        redelivered.ack()

    def test_reject_requeue_makes_message_claimable_again(self):
        self._produce(1)
        channel = self._connection().channel()
        message = channel.basic_get('durable_q', no_ack=False)
        message.reject(requeue=True)
        redelivered = channel.basic_get('durable_q', no_ack=False)
        assert redelivered.payload == {'n': 0}
        redelivered.ack()

    def test_no_ack_removes_file_before_delivery(self):
        self._produce(2)
        channel = self._connection().channel()
        message = channel.basic_get('durable_q', no_ack=True)
        assert message is not None
        # one file delivered no_ack is gone, the other one stays
        assert len(self._message_files()) == 1

        received = []
        consumer = Consumer(channel, [self.queue], no_ack=True,
                            callbacks=[lambda body, msg: received.append(msg)])
        consumer.consume()
        channel.drain_events(timeout=5)
        assert received
        assert self._message_files() == []

    def test_message_count_and_purge_only_count_claimable(self):
        self._produce(3)
        channel = self._connection().channel()
        other = self._connection().channel()

        declared = channel.queue_declare(queue='durable_q')
        assert declared.message_count == 3

        first = channel.basic_get('durable_q', no_ack=False)
        second = other.basic_get('durable_q', no_ack=False)
        assert channel.queue_declare(
            queue='durable_q').message_count == 1

        # purge only removes the single claimable delivery
        assert channel.queue_purge('durable_q') == 1
        assert channel.queue_declare(
            queue='durable_q').message_count == 0
        # purged messages never come back
        first.requeue()
        second.requeue()
        remaining = sorted(
            m.payload['n']
            for m in (channel.basic_get('durable_q'),
                      channel.basic_get('durable_q'))
            if m is not None
        )
        assert remaining == [0, 1]

    def test_channel_close_releases_unsettled_deliveries(self):
        self._produce(1)
        connection = self._connection()
        channel = connection.channel()
        message = channel.basic_get('durable_q', no_ack=False)
        assert message.payload == {'n': 0}
        channel.close()

        reopened = self._connection().channel()
        redelivered = reopened.basic_get('durable_q', no_ack=False)
        assert redelivered is not None
        assert redelivered.payload == {'n': 0}
        redelivered.ack()

    def test_fanout_copies_are_independent(self):
        folder = tempfile.mkdtemp()
        control = tempfile.mkdtemp()
        connection = Connection(transport='filesystem', transport_options={
            'data_folder_in': folder,
            'data_folder_out': folder,
            'control_folder': control,
            'durable_ack': True,
        })
        connection.connect()
        channel = connection.channel()
        fanout = Exchange('durable_fanout', type='fanout')
        queue1 = Queue('durable_fq1', exchange=fanout)
        queue2 = Queue('durable_fq2', exchange=fanout)
        queue1(channel).declare()
        queue2(channel).declare()
        Producer(channel).publish({'hello': 'fanout'}, exchange=fanout)

        first = channel.basic_get('durable_fq1', no_ack=False)
        second = channel.basic_get('durable_fq2', no_ack=False)
        assert first is not None and second is not None
        fq2_files = [name for name in os.listdir(folder)
                     if name.endswith('.durable_fq2.msg')]
        first.ack()
        # settling the first copy does not remove the other copy's file
        assert all(os.path.exists(os.path.join(folder, name))
                   for name in fq2_files)
        second.ack()
        assert not [name for name in os.listdir(folder)
                    if name.endswith('.msg')]

    def test_crashed_process_unsettled_delivery_is_redelivered(self):
        ctx = multiprocessing.get_context('spawn')
        self._produce(1)
        ready = ctx.Event()
        process = ctx.Process(
            target=_crash_after_claim,
            args=(self.data_folder_in, self.data_folder_out,
                  self.control_folder, ready),
        )
        process.start()
        assert ready.wait(20)
        process.join(20)
        assert process.exitcode == 0

        reopened = self._connection().channel()
        redelivered = reopened.basic_get('durable_q', no_ack=False)
        assert redelivered is not None
        assert redelivered.payload == {'n': 0}
        assert redelivered.headers == {'x-header': 'h0'}
        assert redelivered.properties['correlation_id'] == 'cid-0'
        redelivered.ack()

    def test_other_process_consumes_while_callback_blocks(self):
        ctx = multiprocessing.get_context('spawn')
        self._produce(2)
        ready = ctx.Event()
        blocker = ctx.Process(
            target=_blocking_consumer,
            args=(self.data_folder_in, self.data_folder_out,
                  self.control_folder, ready),
        )
        blocker.start()
        try:
            assert ready.wait(20)
            channel = self._connection().channel()
            message = channel.basic_get('durable_q', no_ack=False)
            assert message is not None
            assert message.payload == {'n': 1}
            message.ack()
            # the blocked delivery is not visible to anyone else
            assert channel.basic_get('durable_q') is None
        finally:
            blocker.terminate()
            blocker.join(20)

        # after the blocked process dies, its delivery is claimable again
        reopened = self._connection().channel()
        redelivered = reopened.basic_get('durable_q', no_ack=False)
        assert redelivered is not None
        assert redelivered.payload == {'n': 0}
        redelivered.ack()


@t.skip.if_win32
class test_FilesystemLegacyBehaviorUnchanged:

    def setup_method(self):
        self.data_folder_in = tempfile.mkdtemp()
        self.data_folder_out = tempfile.mkdtemp()
        self.control_folder = tempfile.mkdtemp()

    def test_get_removes_file_without_durable_ack(self):
        producer_connection = Connection(transport='filesystem',
                                         transport_options={
                                             'data_folder_in':
                                                 self.data_folder_out,
                                             'data_folder_out':
                                                 self.data_folder_in,
                                             'control_folder':
                                                 self.control_folder,
                                         })
        producer_connection.connect()
        queue = Queue('legacy_q', routing_key='legacy_q')
        Producer(producer_connection.channel()).publish(
            {'n': 0}, declare=[queue], routing_key='legacy_q')

        consumer_connection = Connection(transport='filesystem',
                                         transport_options={
                                             'data_folder_in':
                                                 self.data_folder_in,
                                             'data_folder_out':
                                                 self.data_folder_out,
                                             'control_folder':
                                                 self.control_folder,
                                         })
        consumer_connection.connect()
        channel = consumer_connection.channel()
        message = channel.basic_get('legacy_q')
        assert message.payload == {'n': 0}
        assert [name for name in os.listdir(self.data_folder_in)
                if name.endswith('.msg')] == []
        assert not os.path.exists(
            os.path.join(self.data_folder_in, DURABLE_ACK_MARKER))
