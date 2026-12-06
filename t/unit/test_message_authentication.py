"""Tests for HMAC-SHA256 message authentication.

Covers signed publishing with ``Producer.publish(signing_key=...,
signed_queues=...)``, authenticated subscription via
``Consumer(..., verify_key=...)`` and synchronous polling via
``Queue.get(verify_key=...)``.  All scenarios run against the in-memory
fanout transport.
"""

from __future__ import annotations

from collections import defaultdict
from unittest.mock import Mock

import pytest

from kombu import Connection, Consumer, Exchange, Producer, Queue
from kombu.exceptions import MessageAuthenticationError
from kombu.security import (
    SIGNATURE_HEADER,
    SIGNED_QUEUES_HEADER,
    sign_message,
    validate_signing_key,
    validate_signed_queues,
    validate_verify_key,
    verify_message,
)

KEY = b'test-signing-key'
OTHER_KEY = b'a-different-key'
BODY = {'hello': 'world', 'number': 42}


@pytest.fixture
def fanout_env():
    """Memory transport fanout setup shared by the authentication tests."""
    from kombu.transport import memory

    connection = Connection('memory://')
    exchange = Exchange('auth_fanout', type='fanout')
    queues = {
        name: Queue(name, exchange)
        for name in ('auth_q1', 'auth_q2', 'auth_q3')
    }
    channel = connection.channel()
    producer = Producer(channel, exchange)
    yield {
        'connection': connection,
        'channel': channel,
        'exchange': exchange,
        'producer': producer,
        'queues': queues,
    }
    connection.close()
    connection.transport.state.clear()
    memory.Channel.queues = {}
    memory.Channel.events = defaultdict(set)


def _drain(connection, times=1):
    for _ in range(times):
        connection.drain_events(timeout=1)


# ---------------------------------------------------------------------------
# pure signing helpers
# ---------------------------------------------------------------------------

class test_signing_helpers:

    def test_sign_and_verify_roundtrip(self):
        signature, names = sign_message(
            KEY, b'body', 'application/json', 'utf-8', ['b', 'a'])

        class _M:
            body = b'body'
            content_type = 'application/json'
            content_encoding = 'utf-8'
            headers = {
                SIGNATURE_HEADER: signature,
                SIGNED_QUEUES_HEADER: names,
            }

        # the header stores the canonical, sorted queue name set
        assert names == ['a', 'b']
        verify_message(KEY, _M(), 'a')
        verify_message(KEY, _M(), 'b')

    @pytest.mark.parametrize('key', [b'', '', b'x'[0:0], 'str', 1, None])
    def test_validate_signing_key_rejects_bad_values(self, key):
        with pytest.raises(ValueError):
            validate_signing_key(key)

    @pytest.mark.parametrize('names', [
        [], [''], ['a', 'a'], ['a', ''], [1], 'a', ('a',), {'a'}, None,
    ])
    def test_validate_signed_queues_rejects_bad_values(self, names):
        with pytest.raises(ValueError):
            validate_signed_queues(names)

    def test_validate_verify_key_none_disables_auth(self):
        assert validate_verify_key(None) is None

    @pytest.mark.parametrize('key', [b'', 'str', 1, b'x'[:0]])
    def test_validate_verify_key_rejects_bad_values(self, key):
        with pytest.raises(ValueError):
            validate_verify_key(key)

    def test_verify_rejects_tampered_body(self):
        signature, names = sign_message(
            KEY, b'body', 'application/json', 'utf-8', ['q'])

        class _M:
            body = b'tampered'
            content_type = 'application/json'
            content_encoding = 'utf-8'
            headers = {
                SIGNATURE_HEADER: signature,
                SIGNED_QUEUES_HEADER: names,
            }

        with pytest.raises(MessageAuthenticationError):
            verify_message(KEY, _M(), 'q')

    def test_verify_rejects_queues_not_in_signed_set(self):
        signature, names = sign_message(
            KEY, b'body', 'application/json', 'utf-8', ['q1'])

        class _M:
            body = b'body'
            content_type = 'application/json'
            content_encoding = 'utf-8'
            headers = {
                SIGNATURE_HEADER: signature,
                SIGNED_QUEUES_HEADER: names,
            }

        with pytest.raises(MessageAuthenticationError):
            verify_message(KEY, _M(), 'Q1')  # case-sensitive
        with pytest.raises(MessageAuthenticationError):
            verify_message(KEY, _M(), 'q2')

    @pytest.mark.parametrize('headers', [
        {},
        {SIGNATURE_HEADER: '', SIGNED_QUEUES_HEADER: ['q']},
        {SIGNATURE_HEADER: 'abc', SIGNED_QUEUES_HEADER: []},
        {SIGNATURE_HEADER: 'abc', SIGNED_QUEUES_HEADER: ['']},
        {SIGNATURE_HEADER: 123, SIGNED_QUEUES_HEADER: ['q']},
    ])
    def test_verify_rejects_malformed_headers(self, headers):
        class _M:
            body = b'body'
            content_type = 'application/json'
            content_encoding = 'utf-8'

        _M.headers = headers
        with pytest.raises(MessageAuthenticationError):
            verify_message(KEY, _M(), 'q')


# ---------------------------------------------------------------------------
# Producer.publish
# ---------------------------------------------------------------------------

class test_signed_publish:

    def test_omitting_both_arguments_publishes_as_usual(self, fanout_env):
        env = fanout_env
        q = env['queues']['auth_q1']
        env['producer'].publish(BODY, declare=[q])
        message = q(env['channel']).get(no_ack=True)
        assert message.payload == BODY
        assert SIGNATURE_HEADER not in message.headers

    @pytest.mark.parametrize('kwargs', [
        {'signing_key': KEY},
        {'signed_queues': ['auth_q1']},
    ])
    def test_only_one_argument_raises_value_error(self, fanout_env, kwargs):
        env = fanout_env
        q = env['queues']['auth_q1']
        with pytest.raises(ValueError):
            env['producer'].publish(BODY, declare=[q], **kwargs)
        # nothing was published
        assert q(env['channel']).get(no_ack=True) is None

    @pytest.mark.parametrize('key', [b'', 'not-bytes', 42, bytearray(b'x')])
    def test_invalid_signing_key_raises_value_error(self, fanout_env, key):
        env = fanout_env
        with pytest.raises(ValueError):
            env['producer'].publish(
                BODY, signing_key=key, signed_queues=['auth_q1'])

    @pytest.mark.parametrize('names', [
        [], [''], ['auth_q1', 'auth_q1'], ['auth_q1', 1],
        'auth_q1', ('auth_q1',), None,
    ])
    def test_invalid_signed_queues_raises_value_error(
            self, fanout_env, names):
        env = fanout_env
        with pytest.raises(ValueError):
            env['producer'].publish(
                BODY, signing_key=KEY, signed_queues=names)

    def test_invalid_arguments_do_not_publish(self, fanout_env):
        env = fanout_env
        q = env['queues']['auth_q1']
        with pytest.raises(ValueError):
            env['producer'].publish(
                BODY, signing_key=KEY, signed_queues=[], declare=[q])
        assert q(env['channel']).get(no_ack=True) is None

    def test_signed_message_carries_signature_headers(self, fanout_env):
        env = fanout_env
        q = env['queues']['auth_q1']
        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'], declare=[q])
        message = q(env['channel']).get(no_ack=True)
        assert isinstance(message.headers[SIGNATURE_HEADER], str)
        assert message.headers[SIGNED_QUEUES_HEADER] == ['auth_q1']

    def test_signature_covers_content_metadata(self, fanout_env):
        env = fanout_env
        q = env['queues']['auth_q1']
        env['producer'].publish(
            b'raw', content_type='application/octet-stream',
            signing_key=KEY, signed_queues=['auth_q1'], declare=[q])
        message = q(env['channel']).get(no_ack=True, verify_key=KEY)
        assert message.body == b'raw'
        assert message.content_type == 'application/octet-stream'
        assert message.content_encoding == 'binary'

    def test_signature_authenticates_pre_compression_body(self, fanout_env):
        env = fanout_env
        q = env['queues']['auth_q1']
        env['producer'].publish(
            {'compressed': 'x' * 200}, compression='zlib',
            signing_key=KEY, signed_queues=['auth_q1'], declare=[q])
        message = q(env['channel']).get(no_ack=True, verify_key=KEY)
        assert message.payload == {'compressed': 'x' * 200}

    def test_retry_keeps_signed_content_identical(self, fanout_env):
        import copy
        from unittest.mock import patch

        env = fanout_env
        channel = env['channel']
        original = channel.basic_publish
        captured = []
        attempts = {'n': 0}

        def flaky(message, **kwargs):
            captured.append(copy.deepcopy(message))
            attempts['n'] += 1
            if attempts['n'] < 3:
                raise ConnectionRefusedError('connection lost')
            return original(message, **kwargs)

        with patch.object(channel, 'basic_publish', flaky):
            env['producer'].publish(
                BODY, signing_key=KEY, signed_queues=['auth_q1'],
                retry=True, retry_policy={
                    'max_retries': 5, 'interval_start': 0,
                    'interval_step': 0, 'interval_max': 0,
                    'retry_errors': (ConnectionRefusedError,),
                })

        assert attempts['n'] == 3
        assert len({m['body'] for m in captured}) == 1
        assert len({m['headers'][SIGNATURE_HEADER] for m in captured}) == 1
        assert len({
            tuple(m['headers'][SIGNED_QUEUES_HEADER]) for m in captured
        }) == 1
        assert len({m['content-type'] for m in captured}) == 1
        assert len({m['content-encoding'] for m in captured}) == 1


# ---------------------------------------------------------------------------
# Queue.get(verify_key=...)
# ---------------------------------------------------------------------------

class test_queue_get_verification:

    def test_authorized_queue_passes(self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        q2 = env['queues']['auth_q2']
        env['producer'].publish(
            BODY, signing_key=KEY,
            signed_queues=['auth_q1', 'auth_q2'], declare=[q1, q2])

        for queue in (q1, q2):
            message = queue(env['channel']).get(
                no_ack=True, verify_key=KEY)
            assert message.payload == BODY
            assert message.content_type == 'application/json'
            assert message.content_encoding == 'utf-8'

    def test_unauthorized_queue_is_rejected(self, fanout_env):
        env = fanout_env
        q3 = env['queues']['auth_q3']
        env['producer'].publish(
            BODY, signing_key=KEY,
            signed_queues=['auth_q1', 'auth_q2'], declare=[q3])
        with pytest.raises(MessageAuthenticationError):
            q3(env['channel']).get(no_ack=True, verify_key=KEY)

    def test_authorization_is_case_sensitive(self, fanout_env):
        env = fanout_env
        upper = Queue('AUTH_Q1', env['exchange'])
        upper(env['channel']).declare()
        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'],
            declare=[upper])
        with pytest.raises(MessageAuthenticationError):
            upper(env['channel']).get(no_ack=True, verify_key=KEY)

        env['producer'].publish(
            BODY, signing_key=KEY,
            signed_queues=['auth_q1', 'AUTH_Q1'])
        message = upper(env['channel']).get(no_ack=True, verify_key=KEY)
        assert message.payload == BODY

    def test_routing_key_is_not_used_for_authorization(self, fanout_env):
        # fanout messages carry an empty routing key; even though the
        # broker routed a copy into q3, only the actual recipient queue
        # name is considered -- never the routing key nor any name
        # claimed by the message itself.
        env = fanout_env
        q3 = env['queues']['auth_q3']
        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'], declare=[q3])
        message = q3(env['channel']).get(no_ack=True)  # raw access works
        assert message.delivery_info['routing_key'] == ''
        with pytest.raises(MessageAuthenticationError):
            verify_message(KEY, message, q3.name)

    def test_unsigned_message_is_rejected(self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        env['producer'].publish(BODY, declare=[q1])
        with pytest.raises(MessageAuthenticationError):
            q1(env['channel']).get(no_ack=True, verify_key=KEY)

    def test_wrong_key_is_rejected(self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'], declare=[q1])
        with pytest.raises(MessageAuthenticationError):
            q1(env['channel']).get(no_ack=True, verify_key=OTHER_KEY)

    def test_empty_queue_still_returns_none(self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        q1(env['channel']).declare()
        assert q1(env['channel']).get(no_ack=True, verify_key=KEY) is None

    def test_omitting_verify_key_keeps_legacy_behavior(self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        env['producer'].publish(BODY, declare=[q1])
        message = q1(env['channel']).get(no_ack=True)
        assert message.payload == BODY
        assert q1(env['channel']).get(no_ack=True, verify_key=None) is None

    def test_invalid_verify_key_raises_value_error(self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        for bad in (b'', 'str', 1):
            with pytest.raises(ValueError):
                q1(env['channel']).get(verify_key=bad)

    def test_body_is_not_deserialized_on_failure(self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'], declare=[q1])
        message = q1(env['channel']).get(no_ack=True)
        message.body = message.body.replace(b'42', b'43')
        assert message._decoded_cache is None
        with pytest.raises(MessageAuthenticationError):
            verify_message(KEY, message, q1.name)
        assert message._decoded_cache is None

    def test_requeued_message_verifies_again_on_authorized_queue(
            self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'], declare=[q1])
        message = q1(env['channel']).get(verify_key=KEY)
        assert message.payload == BODY
        message.requeue()
        redelivered = q1(env['channel']).get(no_ack=True, verify_key=KEY)
        assert redelivered.payload == BODY


# ---------------------------------------------------------------------------
# Consumer(verify_key=...)
# ---------------------------------------------------------------------------

class test_consumer_verification:

    def _consumer(self, env, *queue_names, **kwargs):
        queues = [env['queues'][name] for name in queue_names]
        consumer = Consumer(env['connection'].channel(), queues,
                            verify_key=kwargs.get('verify_key', KEY),
                            no_ack=True)
        consumer.declare()
        return consumer

    def test_authorized_message_reaches_callback(self, fanout_env):
        env = fanout_env
        q1 = env['queues']['auth_q1']
        received = []
        consumer = self._consumer(env, 'auth_q1')
        consumer.register_callback(
            lambda body, message: received.append((body, message)))
        consumer.consume()

        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'], declare=[q1])
        _drain(env['connection'])

        body, message = received[0]
        assert body == BODY
        assert message.content_type == 'application/json'
        assert message.content_encoding == 'utf-8'
        assert message.decode() == BODY
        assert message.payload == BODY

    def test_on_message_receives_only_authenticated_message(
            self, fanout_env):
        env = fanout_env
        on_message = Mock()
        consumer = Consumer(
            env['connection'].channel(), [env['queues']['auth_q1']],
            verify_key=KEY, on_message=on_message, no_ack=True)
        consumer.declare()
        consumer.consume()

        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'])
        _drain(env['connection'])
        on_message.assert_called_once()

    def test_unauthorized_queue_fails_even_with_fanout_copy(
            self, fanout_env):
        env = fanout_env
        errors, accepted = [], []
        c_unauth = Consumer(
            env['connection'].channel(), [env['queues']['auth_q3']],
            verify_key=KEY, no_ack=True,
            on_decode_error=lambda message, exc: errors.append(exc))
        c_unauth.declare()
        c_unauth.consume()
        c_auth = Consumer(
            env['connection'].channel(), [env['queues']['auth_q1']],
            verify_key=KEY, no_ack=True,
            callbacks=[lambda body, message: accepted.append(body)])
        c_auth.declare()
        c_auth.consume()

        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'])
        _drain(env['connection'], 2)

        assert accepted == [BODY]
        assert len(errors) == 1
        assert isinstance(errors[0], MessageAuthenticationError)

    def test_unsigned_message_goes_to_on_decode_error_once(
            self, fanout_env):
        env = fanout_env
        errors, callback, on_message = [], Mock(), Mock()
        consumer = Consumer(
            env['connection'].channel(), [env['queues']['auth_q1']],
            verify_key=KEY, callbacks=[callback], on_message=on_message,
            on_decode_error=lambda message, exc: errors.append(exc),
            no_ack=True)
        consumer.declare()
        consumer.consume()

        env['producer'].publish(BODY)
        _drain(env['connection'])

        assert len(errors) == 1
        assert isinstance(errors[0], MessageAuthenticationError)
        callback.assert_not_called()
        on_message.assert_not_called()

    def test_unsigned_message_raises_without_on_decode_error(
            self, fanout_env):
        env = fanout_env
        consumer = Consumer(
            env['connection'].channel(), [env['queues']['auth_q2']],
            verify_key=KEY, no_ack=True)
        consumer.declare()
        consumer.consume()

        env['producer'].publish(BODY, declare=consumer.queues)
        with pytest.raises(MessageAuthenticationError):
            _drain(env['connection'])

    def test_failed_auth_does_not_deserialize(self, fanout_env):
        env = fanout_env
        captured = []
        consumer = Consumer(
            env['connection'].channel(), [env['queues']['auth_q1']],
            verify_key=KEY, no_ack=True,
            on_decode_error=lambda message, exc: captured.append(message))
        consumer.declare()
        consumer.consume()

        env['producer'].publish(
            BODY, signing_key=OTHER_KEY, signed_queues=['auth_q1'])
        _drain(env['connection'])

        message = captured[0]
        assert message._decoded_cache is None

    def test_consumer_without_verify_key_keeps_legacy_behavior(
            self, fanout_env):
        env = fanout_env
        received = []
        consumer = Consumer(
            env['connection'].channel(), [env['queues']['auth_q1']],
            callbacks=[lambda body, message: received.append(body)],
            no_ack=True)
        consumer.declare()
        consumer.consume()

        env['producer'].publish(BODY)
        _drain(env['connection'])
        assert received == [BODY]

    def test_invalid_verify_key_raises_value_error(self, fanout_env):
        env = fanout_env
        for bad in (b'', 'str', 1):
            with pytest.raises(ValueError):
                Consumer(env['connection'].channel(),
                         [env['queues']['auth_q1']], verify_key=bad)

    def test_requeued_message_is_authenticated_again(self, fanout_env):
        env = fanout_env
        got = []
        consumer = Consumer(
            env['connection'].channel(), [env['queues']['auth_q1']],
            verify_key=KEY,
            callbacks=[lambda body, message: got.append((body, message))])
        consumer.declare()
        consumer.consume()

        env['producer'].publish(
            BODY, signing_key=KEY, signed_queues=['auth_q1'])
        _drain(env['connection'])
        got[0][1].requeue()
        _drain(env['connection'])

        assert [body for body, _ in got] == [BODY, BODY]


# ---------------------------------------------------------------------------
# SimpleQueue / SimpleBuffer
# ---------------------------------------------------------------------------

def _reset_memory_transport(connection):
    from kombu.transport import memory
    connection.transport.state.clear()
    memory.Channel.queues = {}
    memory.Channel.events = defaultdict(set)


class test_simple_interface_verification:

    def test_get_nowait_with_verify_key(self):
        connection = Connection('memory://')
        try:
            queue = connection.SimpleQueue('simple_auth_queue')
            queue.producer.publish(
                BODY, signing_key=KEY,
                signed_queues=['simple_auth_queue'])
            message = queue.get_nowait(verify_key=KEY)
            assert message.payload == BODY

            queue.producer.publish(BODY)
            with pytest.raises(MessageAuthenticationError):
                queue.get_nowait(verify_key=KEY)
        finally:
            connection.close()
            _reset_memory_transport(connection)

    def test_blocking_get_with_verify_key(self):
        connection = Connection('memory://')
        try:
            queue = connection.SimpleQueue('simple_auth_blocking',
                                           no_ack=True)
            queue.producer.publish(
                BODY, signing_key=KEY,
                signed_queues=['simple_auth_blocking'])
            message = queue.get(timeout=1, verify_key=KEY)
            assert message.payload == BODY
        finally:
            connection.close()
            _reset_memory_transport(connection)

    def test_empty_queue_still_raises_empty_with_verify_key(self):
        from queue import Empty

        connection = Connection('memory://')
        try:
            queue = connection.SimpleBuffer('simple_auth_empty')
            with pytest.raises(Empty):
                queue.get_nowait(verify_key=KEY)
        finally:
            connection.close()
            _reset_memory_transport(connection)
