"""In-memory transport module for Kombu.

Simple transport using memory for storing messages.
Messages can be passed only between threads.

Features
========
* Type: Virtual
* Supports Direct: Yes
* Supports Topic: Yes
* Supports Fanout: Yes
* Supports Priority: No
* Supports TTL: Yes

Connection String
=================
Connection string is in the following format:

.. code-block::

    memory://

Virtual host isolation
======================
By default the whole process shares a single broker state, so every
``memory`` connection sees the same exchanges, bindings, queues and
messages.  Passing the ``isolate_vhost`` transport option splits that
state by :attr:`~kombu.Connection.virtual_host`::

    >>> Connection(
    ...     transport='memory',
    ...     virtual_host='jobs',
    ...     transport_options={'isolate_vhost': True},
    ... )

Connections using the same non-empty, case-sensitive virtual host name
share their topology and queued messages, while different host names,
and connections without isolation, stay fully separated.  The default
virtual host is ``/``.

The state of an isolated host can be wiped at any time with
:meth:`kombu.Connection.reset_memory_vhost`.  Connections, channels and
messages created before the reset are invalidated afterwards and raise
:class:`~kombu.exceptions.MemoryVhostResetError`; close the stale
connection and call :meth:`~kombu.Connection.connect` to attach to the
fresh host state.
"""

from __future__ import annotations

import threading
from collections import defaultdict
from contextlib import contextmanager
from queue import Queue

from kombu.exceptions import MemoryVhostResetError

from . import base, virtual


def get_isolated_vhost(client):
    """Return the isolated virtual host name for a connection.

    Returns :const:`None` when the ``isolate_vhost`` transport option is
    omitted or falsy.

    Raises
    ------
        ValueError: if ``isolate_vhost`` is not a boolean, or when it is
            enabled and the virtual host is not a non-empty string.
    """
    transport_options = client.transport_options or {}
    if 'isolate_vhost' not in transport_options:
        return None
    isolate_vhost = transport_options['isolate_vhost']
    if not isinstance(isolate_vhost, bool):
        raise ValueError(
            "transport option 'isolate_vhost' must be a boolean, "
            f'got {isolate_vhost!r}')
    if not isolate_vhost:
        return None
    virtual_host = client.virtual_host
    if not isinstance(virtual_host, str) or not virtual_host:
        raise ValueError(
            'an isolated memory virtual host must be a non-empty string, '
            f'got {virtual_host!r}')
    return virtual_host


class _VhostState:
    """All broker state owned by a single isolated virtual host."""

    def __init__(self):
        self.broker_state = virtual.BrokerState()
        self.queues = {}
        self.events = defaultdict(set)
        #: Bumped every time the host is reset.  Channels record the
        #: generation they belong to so that stale channels can be told
        #: apart from channels attached to the fresh host state.
        self.generation = 0
        self.lock = threading.RLock()

    def reset(self):
        """Clear every exchange, binding, queue and queued message.

        The clear and the generation bump happen atomically, so an
        operation that started before the reset either completes against
        the old state or fails the generation check; it can never touch
        the freshly installed state.
        """
        with self.lock:
            self.broker_state.clear()
            self.queues.clear()
            self.events.clear()
            self.generation += 1


class _VhostRegistry:
    """Process-wide registry holding the state of isolated memory hosts."""

    def __init__(self):
        self._vhosts = {}
        self._lock = threading.Lock()

    def get(self, virtual_host):
        with self._lock:
            try:
                return self._vhosts[virtual_host]
            except KeyError:
                state = _VhostState()
                self._vhosts[virtual_host] = state
                return state

    def reset(self, virtual_host):
        """Reset one host without touching any of the other hosts."""
        with self._lock:
            try:
                state = self._vhosts[virtual_host]
            except KeyError:
                # Nothing was ever declared on this host: install a fresh
                # generation so that connections racing with the reset can
                # only observe a complete state, before or after it.
                state = _VhostState()
                state.generation = 1
                self._vhosts[virtual_host] = state
                return state
        state.reset()
        return state

    def clear(self):
        """Forget every isolated host (used by test fixtures)."""
        with self._lock:
            self._vhosts.clear()


#: State of every isolated memory virtual host, shared process-wide.
_vhost_registry = _VhostRegistry()


class Channel(virtual.Channel):
    """In-memory Channel."""

    events = defaultdict(set)
    queues = {}
    do_restore = False
    supports_fanout = True

    def __init__(self, connection, **kwargs):
        super().__init__(connection, **kwargs)
        self._vhost_state = getattr(connection, '_vhost_state', None)
        if self._vhost_state is not None:
            with self._vhost_state.lock:
                self._vhost_generation = self._vhost_state.generation
                self.queues = self._vhost_state.queues
                self.events = self._vhost_state.events
        else:
            self._vhost_generation = None

    def _raise_if_vhost_reset(self):
        if self._vhost_state is None:
            return
        if self._vhost_generation != self._vhost_state.generation:
            raise MemoryVhostResetError(
                'The memory virtual host backing this channel has been '
                'reset; close the connection and reconnect before reusing '
                'it')

    @contextmanager
    def _vhost_lock(self):
        # No-op for connections without isolated virtual hosts.
        if self._vhost_state is None:
            yield
        else:
            with self._vhost_state.lock:
                self._raise_if_vhost_reset()
                yield

    @property
    def state(self):
        """Broker state containing exchanges and bindings."""
        if self._vhost_state is None:
            return self.connection.state
        self._raise_if_vhost_reset()
        return self._vhost_state.broker_state

    def _has_queue(self, queue, **kwargs):
        with self._vhost_lock():
            return queue in self.queues

    def _new_queue(self, queue, **kwargs):
        with self._vhost_lock():
            if queue not in self.queues:
                self.queues[queue] = Queue()

    def _get(self, queue, timeout=None):
        with self._vhost_lock():
            return self._queue_for(queue).get(block=False)

    def _queue_for(self, queue):
        # Callers already hold the virtual host lock when isolation is
        # enabled; only the legacy shared state needs a generation check.
        self._raise_if_vhost_reset()
        if queue not in self.queues:
            self.queues[queue] = Queue()
        return self.queues[queue]

    def _queue_bind(self, *args):
        pass

    def _put_fanout(self, exchange, message, routing_key=None, **kwargs):
        with self._vhost_lock():
            for queue in self._lookup(exchange, routing_key):
                self._queue_for(queue).put(message)

    def _put(self, queue, message, **kwargs):
        with self._vhost_lock():
            self._queue_for(queue).put(message)

    def _size(self, queue):
        with self._vhost_lock():
            return self._queue_for(queue).qsize()

    def _delete(self, queue, *args, **kwargs):
        with self._vhost_lock():
            self.queues.pop(queue, None)

    def _purge(self, queue):
        with self._vhost_lock():
            q = self._queue_for(queue)
            size = q.qsize()
            q.queue.clear()
            return size

    def exchange_declare(self, *args, **kwargs):
        with self._vhost_lock():
            return super().exchange_declare(*args, **kwargs)

    def exchange_delete(self, *args, **kwargs):
        with self._vhost_lock():
            return super().exchange_delete(*args, **kwargs)

    def queue_declare(self, *args, **kwargs):
        with self._vhost_lock():
            return super().queue_declare(*args, **kwargs)

    def queue_delete(self, *args, **kwargs):
        with self._vhost_lock():
            return super().queue_delete(*args, **kwargs)

    def queue_bind(self, *args, **kwargs):
        with self._vhost_lock():
            return super().queue_bind(*args, **kwargs)

    def queue_unbind(self, *args, **kwargs):
        with self._vhost_lock():
            return super().queue_unbind(*args, **kwargs)

    def queue_purge(self, *args, **kwargs):
        with self._vhost_lock():
            return super().queue_purge(*args, **kwargs)

    def basic_publish(self, *args, **kwargs):
        with self._vhost_lock():
            return super().basic_publish(*args, **kwargs)

    def basic_consume(self, *args, **kwargs):
        with self._vhost_lock():
            return super().basic_consume(*args, **kwargs)

    def basic_get(self, *args, **kwargs):
        with self._vhost_lock():
            return super().basic_get(*args, **kwargs)

    def basic_ack(self, *args, **kwargs):
        with self._vhost_lock():
            return super().basic_ack(*args, **kwargs)

    def basic_reject(self, *args, **kwargs):
        with self._vhost_lock():
            return super().basic_reject(*args, **kwargs)

    def drain_events(self, *args, **kwargs):
        with self._vhost_lock():
            return super().drain_events(*args, **kwargs)

    def close(self):
        if self._vhost_state is None:
            super().close()
            for queue in self.queues.values():
                queue.empty()
            self.queues = {}
        else:
            # Isolated host state is shared and must survive the closing
            # of a single connection.  The base implementation only
            # cancels consumers and requeues unacknowledged messages,
            # without touching the shared exchanges, bindings or queues.
            super().close()

    def after_reply_message_received(self, queue):
        pass


class Transport(virtual.Transport):
    """In-memory Transport."""

    Channel = Channel

    #: memory backend state is global.
    global_state = virtual.BrokerState()

    implements = base.Transport.implements

    driver_type = 'memory'
    driver_name = 'memory'

    def __init__(self, client, **kwargs):
        super().__init__(client, **kwargs)
        self.state = self.global_state
        self._vhost_name = None
        self._vhost_state = None
        self._vhost_generation = None

    def _bind_isolated_vhost(self):
        """Validate the options and bind to the isolated virtual host.

        Called when the connection is established so that invalid
        configuration raises :exc:`ValueError` from ``connect()``.
        """
        virtual_host = get_isolated_vhost(self.client)
        if virtual_host is None:
            return
        self._vhost_name = virtual_host
        self._vhost_state = _vhost_registry.get(virtual_host)
        with self._vhost_state.lock:
            self._vhost_generation = self._vhost_state.generation

    def _raise_if_vhost_reset(self):
        if self._vhost_state is None:
            return
        if self._vhost_generation != self._vhost_state.generation:
            raise MemoryVhostResetError(
                f'Memory virtual host {self._vhost_name!r} was reset; '
                'close the connection and connect again to use the fresh '
                'host state')

    @property
    def isolated_vhost(self):
        """Name of the isolated virtual host, or :const:`None`."""
        return self._vhost_name

    def establish_connection(self):
        self._bind_isolated_vhost()
        return super().establish_connection()

    def verify_connection(self, connection):
        if self._vhost_state is not None and (
                self._vhost_generation != self._vhost_state.generation):
            # A reset generation is reported as disconnected, so that the
            # connection layer re-runs the connection factory and hits the
            # generation guard instead of silently using stale state.
            return False
        return super().verify_connection(connection)

    def create_channel(self, connection):
        self._raise_if_vhost_reset()
        return super().create_channel(connection)

    def drain_events(self, connection, timeout=None):
        self._raise_if_vhost_reset()
        return super().drain_events(connection, timeout=timeout)

    def reset_vhost(self):
        """Reset the isolated virtual host this transport is bound to."""
        self._raise_if_vhost_reset()
        state = _vhost_registry.reset(self._vhost_name)
        # This transport (and its client connection) is now stale until
        # it is closed and re-established.
        self._vhost_generation = -1
        return state

    def driver_version(self):
        return 'N/A'
