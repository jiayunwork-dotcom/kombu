"""File-system Transport module for kombu.

Transport using the file-system as the message store. Messages written to the
queue are stored in `data_folder_in` directory and
messages read from the queue are read from `data_folder_out` directory. Both
directories must be created manually. Simple example:

* Producer:

.. code-block:: python

    import kombu

    conn = kombu.Connection(
        'filesystem://', transport_options={
            'data_folder_in': 'data_in', 'data_folder_out': 'data_out'
        }
    )
    conn.connect()

    test_queue = kombu.Queue('test', routing_key='test')

    with conn as conn:
        with conn.default_channel as channel:
            producer = kombu.Producer(channel)
            producer.publish(
                        {'hello': 'world'},
                        retry=True,
                        exchange=test_queue.exchange,
                        routing_key=test_queue.routing_key,
                        declare=[test_queue],
                        serializer='pickle'
            )

* Consumer:

.. code-block:: python

    import kombu

    conn = kombu.Connection(
        'filesystem://', transport_options={
            'data_folder_in': 'data_out', 'data_folder_out': 'data_in'
        }
    )
    conn.connect()

    def callback(body, message):
        print(body, message)
        message.ack()

    test_queue = kombu.Queue('test', routing_key='test')

    with conn as conn:
        with conn.default_channel as channel:
            consumer = kombu.Consumer(
                conn, [test_queue], accept=['pickle']
            )
            consumer.register_callback(callback)
            with consumer:
                conn.drain_events(timeout=1)

Features
========
* Type: Virtual
* Supports Direct: Yes
* Supports Topic: Yes
* Supports Fanout: Yes
* Supports Priority: No
* Supports TTL: No

Connection String
=================
Connection string is in the following format:

.. code-block::

    filesystem://

Transport Options
=================
* ``data_folder_in`` - directory where are messages stored when written
  to queue.
* ``data_folder_out`` - directory from which are messages read when read from
  queue.
* ``store_processed`` - if set to True, all processed messages are backed up to
  ``processed_folder``.
* ``processed_folder`` - directory where are backed up processed files.
* ``control_folder`` - directory where are exchange-queue table stored.
* ``durable_ack`` - if set to True, messages stay in the queue directory until
  they are acknowledged.  See `Durable Acknowledgments`_.

Durable Acknowledgments
=======================
By default the file-system transport removes a message file as soon as it is
handed to a consumer.  If the consumer exits before acknowledging the message,
the message is lost.  Passing ``durable_ack=True`` as a transport option keeps
the full message file in the queue directory for the whole lifetime of the
delivery:

.. code-block:: python

    conn = kombu.Connection(
        'filesystem://',
        transport_options={
            'data_folder_in': 'data_in',
            'data_folder_out': 'data_out',
            'durable_ack': True,
        },
    )
    conn.connect()

When durable acknowledgments are enabled, a message is *claimed* with an
exclusive operating-system lock while it is being delivered.  Other
connections pointing at the same queue directory therefore skip it and keep
scanning for the next available message.  The claim is held for as long as the
receiving channel stays open and the receiving process stays alive:

* ``message.ack()`` or ``message.reject(requeue=False)`` permanently removes
  the message file.
* ``message.requeue()`` or ``message.reject(requeue=True)`` releases the claim
  so the original message file can be claimed again from the same queue.  The
  body, headers and message properties are preserved, only the delivery tag
  changes.
* If the channel is closed (or the process exits, even abruptly) while
  deliveries are unsettled, the operating system releases the locks and the
  untouched message files are redelivered on the next ``get``/``drain_events``
  call.
* With explicit ``no_ack=True`` the message file is removed permanently before
  the delivery, as without durable acknowledgments.

The setting belongs to the queue directory, not to an individual connection.
The first connection that enables it writes a marker file (``.durable_ack``)
into ``data_folder_in``; every later connection using that directory then runs
with durable acknowledgments as well, even if it does not pass the option.
Omitting the option (or passing ``False``) keeps the original behavior on
unmarked directories.  Non-boolean values, or enabling ``durable_ack`` together
with ``store_processed=True``, raise :exc:`ValueError` from
:meth:`~kombu.Connection.connect`.

Fanout copies written to different queues are independent: settling one copy
never touches the files of the other copies, even when the same channel
receives several of them.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import uuid
from collections import namedtuple
from pathlib import Path
from queue import Empty
from time import monotonic

from kombu.exceptions import ChannelError
from kombu.transport import virtual
from kombu.utils.encoding import bytes_to_str, str_to_bytes
from kombu.utils.json import dumps, loads
from kombu.utils.objects import cached_property

VERSION = (1, 0, 0)
__version__ = '.'.join(map(str, VERSION))

# needs win32all to work on Windows
if os.name == 'nt':

    import pywintypes
    import win32con
    import win32file

    LOCK_EX = win32con.LOCKFILE_EXCLUSIVE_LOCK
    # 0 is the default
    LOCK_SH = 0
    LOCK_NB = win32con.LOCKFILE_FAIL_IMMEDIATELY
    __overlapped = pywintypes.OVERLAPPED()

    def lock(file, flags):
        """Create file lock."""
        hfile = win32file._get_osfhandle(file.fileno())
        win32file.LockFileEx(hfile, flags, 0, 0xffff0000, __overlapped)

    def unlock(file):
        """Remove file lock."""
        hfile = win32file._get_osfhandle(file.fileno())
        win32file.UnlockFileEx(hfile, 0, 0xffff0000, __overlapped)


elif os.name == 'posix':

    import fcntl
    from fcntl import LOCK_EX, LOCK_NB, LOCK_SH

    def lock(file, flags):
        """Create file lock."""
        fcntl.flock(file.fileno(), flags)

    def unlock(file):
        """Remove file lock."""
        fcntl.flock(file.fileno(), fcntl.LOCK_UN)


else:
    raise RuntimeError(
        'Filesystem plugin only defined for NT and POSIX platforms')


exchange_queue_t = namedtuple("exchange_queue_t",
                              ["routing_key", "pattern", "queue"])

#: Marker file written into ``data_folder_in`` once a connection has enabled
#: durable acknowledgments for a queue directory.
DURABLE_ACK_MARKER = '.durable_ack'


def _message_sort_key(filename):
    """Sort key preserving the publication order of message files.

    File names start with a millisecond timestamp followed by a time-based
    UUID (uuid1); the clock does not always advance between two rapid
    publications, so the UUID timestamp is used as a tie-breaker instead of
    the raw file name.
    """
    timestamp, sep, rest = filename.partition('_')
    try:
        ms = int(timestamp)
    except ValueError:
        return (-1, filename)
    uuid_part = rest.split('.', 1)[0]
    try:
        return (ms, uuid.UUID(uuid_part).time)
    except (ValueError, AttributeError):
        return (ms, rest)


class DurableClaim(namedtuple('DurableClaim', ['path', 'file'])):
    """An active claim on a durable message file."""


class DurableQoS(virtual.QoS):
    """QoS for durable acknowledgments.

    The message files never leave the queue directory, so acknowledging or
    rejecting a delivery only has to settle the corresponding file claim.
    Tags are therefore removed from the transactional state immediately
    instead of going through the order-sensitive dirty-tag machinery.
    """

    def ack(self, delivery_tag):
        self.channel._delete_claim(delivery_tag)
        self._delivered.pop(delivery_tag, None)

    def reject(self, delivery_tag, requeue=False):
        if requeue:
            # release the lock and keep the original file in place so the
            # queue can claim the same delivery again.
            self.channel._release_claim(delivery_tag)
        else:
            self.channel._delete_claim(delivery_tag)
        self._delivered.pop(delivery_tag, None)

    def restore_unacked(self):
        # nothing to rewrite: releasing the claims makes the original files
        # visible to the next poll of the queue.
        self.channel._release_all_claims()
        errors = []
        self._delivered.clear()
        return errors


class Channel(virtual.Channel):
    """Filesystem Channel."""

    supports_fanout = True

    do_restore = False

    QoS = DurableQoS

    def get_table(self, exchange):
        file = self.control_folder / f"{exchange}.exchange"
        try:
            f_obj = file.open("r")
            try:
                lock(f_obj, LOCK_SH)
                exchange_table = loads(bytes_to_str(f_obj.read()))
                return [exchange_queue_t(*q) for q in exchange_table]
            finally:
                unlock(f_obj)
                f_obj.close()
        except FileNotFoundError:
            return []
        except OSError:
            raise ChannelError(f"Cannot open {file}")

    def _queue_bind(self, exchange, routing_key, pattern, queue):
        file = self.control_folder / f"{exchange}.exchange"
        self.control_folder.mkdir(exist_ok=True)
        queue_val = exchange_queue_t(routing_key or "", pattern or "",
                                     queue or "")
        try:
            if file.exists():
                f_obj = file.open("rb+", buffering=0)
                lock(f_obj, LOCK_EX)
                exchange_table = loads(bytes_to_str(f_obj.read()))
                queues = [exchange_queue_t(*q) for q in exchange_table]
                if queue_val not in queues:
                    queues.insert(0, queue_val)
                    f_obj.seek(0)
                    f_obj.write(str_to_bytes(dumps(queues)))
            else:
                f_obj = file.open("wb", buffering=0)
                lock(f_obj, LOCK_EX)
                queues = [queue_val]
                f_obj.write(str_to_bytes(dumps(queues)))
        finally:
            unlock(f_obj)
            f_obj.close()

    def _put_fanout(self, exchange, payload, routing_key, **kwargs):
        for q in self.get_table(exchange):
            self._put(q.queue, payload, **kwargs)

    def _put(self, queue, payload, **kwargs):
        """Put `message` onto `queue`."""
        # uuid1 embeds a timestamp so that files published within the same
        # millisecond still sort in publication order.
        filename = '{}_{}.{}.msg'.format(int(round(monotonic() * 1000)),
                                         uuid.uuid1(), queue)
        filename = os.path.join(self.data_folder_out, filename)

        try:
            f = open(filename, 'wb', buffering=0)
            lock(f, LOCK_EX)
            f.write(str_to_bytes(dumps(payload)))
        except OSError:
            raise ChannelError(
                f'Cannot add file {filename!r} to directory')
        finally:
            unlock(f)
            f.close()

    def _get(self, queue):
        """Get next message from `queue`."""
        if self.durable_ack:
            return self._get_durable(queue)
        return self._get_legacy(queue)

    def _get_legacy(self, queue):
        """Get next message from `queue`, removing the message file."""
        queue_find = '.' + queue + '.msg'
        folder = os.listdir(self.data_folder_in)
        folder = sorted(folder)
        while len(folder) > 0:
            filename = folder.pop(0)

            # only handle message for the requested queue
            if filename.find(queue_find) < 0:
                continue

            if self.store_processed:
                processed_folder = self.processed_folder
            else:
                processed_folder = tempfile.gettempdir()

            try:
                # move the file to the tmp/processed folder
                shutil.move(os.path.join(self.data_folder_in, filename),
                            processed_folder)
            except OSError:
                # file could be locked, or removed in meantime so ignore
                continue

            filename = os.path.join(processed_folder, filename)
            try:
                f = open(filename, 'rb')
                payload = f.read()
                f.close()
                if not self.store_processed:
                    os.remove(filename)
            except OSError:
                raise ChannelError(
                    f'Cannot read file {filename!r} from queue.')

            return loads(bytes_to_str(payload))

        raise Empty()

    def _get_durable(self, queue):
        """Get next message from `queue` without removing its file.

        The message file is locked exclusively for the lifetime of the
        delivery.  Files that are already claimed are skipped, so each
        delivery has at most one active claim at any time.
        """
        queue_find = '.' + queue + '.msg'
        folder = sorted(os.listdir(self.data_folder_in),
                        key=_message_sort_key)
        for filename in folder:
            # only handle messages for the requested queue
            if filename.find(queue_find) < 0:
                continue

            path = os.path.join(self.data_folder_in, filename)
            try:
                f = open(path, 'rb')
            except FileNotFoundError:
                # removed in the meantime (settled or purged)
                continue
            try:
                # non-blocking: a file already claimed by another channel or
                # process must be skipped immediately.
                lock(f, LOCK_EX | LOCK_NB)
            except BlockingIOError:
                # the delivery still has an active claim
                f.close()
                continue
            except OSError:
                f.close()
                raise ChannelError(f'Cannot lock file {path!r}')

            try:
                payload = f.read()
            except OSError:
                unlock(f)
                f.close()
                raise ChannelError(
                    f'Cannot read file {path!r} from queue.')

            message = loads(bytes_to_str(payload))
            # every (re)delivery gets a fresh delivery tag while the body,
            # headers and all other properties stay untouched.
            message['properties']['delivery_tag'] = self._next_delivery_tag()
            self.durable_claims[message['properties']['delivery_tag']] = \
                DurableClaim(path, f)
            return message

        raise Empty()

    def basic_get(self, queue, no_ack=False, **kwargs):
        """Get a message by direct access (synchronous)."""
        if not (self.durable_ack and no_ack):
            return super().basic_get(queue, no_ack=no_ack, **kwargs)
        try:
            raw_message = self._get(queue)
        except Empty:
            return
        # explicit no_ack: remove the file permanently before delivering
        self._delete_claim(
            raw_message['properties']['delivery_tag'])
        return self.Message(raw_message, channel=self)

    def basic_consume(self, queue, no_ack, callback, consumer_tag, **kwargs):
        """Consume from `queue`."""
        if not (self.durable_ack and no_ack):
            return super().basic_consume(
                queue, no_ack, callback, consumer_tag, **kwargs)

        def _callback(raw_message):
            # explicit no_ack: remove the file permanently before delivering
            self._delete_claim(
                raw_message['properties']['delivery_tag'])
            return callback(self.Message(raw_message, channel=self))

        self._tag_to_queue[consumer_tag] = queue
        self._active_queues.append(queue)
        self.connection._callbacks[queue] = _callback
        self._consumers.add(consumer_tag)
        self._reset_cycle()

    def basic_ack(self, delivery_tag, multiple=False):
        """Acknowledge message and remove its file from the queue."""
        if self.durable_ack:
            self.qos.ack(delivery_tag)
        else:
            super().basic_ack(delivery_tag, multiple=multiple)

    def basic_reject(self, delivery_tag, requeue=False):
        """Reject message, discarding or releasing it for redelivery."""
        if self.durable_ack:
            self.qos.reject(delivery_tag, requeue=requeue)
        else:
            super().basic_reject(delivery_tag, requeue=requeue)

    def basic_recover(self, requeue=False):
        """Recover unacked messages."""
        if requeue:
            return self.qos.restore_unacked()
        raise NotImplementedError('Does not support recover(requeue=False)')

    def _delete_claim(self, delivery_tag):
        """Remove a claimed message file and release its lock."""
        claim = self.durable_claims.pop(delivery_tag, None)
        if claim is None:
            return
        path, f = claim
        try:
            os.remove(path)
        except FileNotFoundError:  # pragma: no cover
            pass
        finally:
            unlock(f)
            f.close()

    def _release_claim(self, delivery_tag):
        """Release a claim while keeping the message file in the queue."""
        claim = self.durable_claims.pop(delivery_tag, None)
        if claim is None:
            return
        _path, f = claim
        unlock(f)
        f.close()

    def _release_all_claims(self):
        """Release every claim held by this channel.

        Once the locks are gone (also when the process dies and the operating
        system releases them automatically), the untouched files become
        claimable again on the next poll of the queue.
        """
        for delivery_tag in list(self.durable_claims):
            self._release_claim(delivery_tag)

    def close(self):
        """Close channel and release all outstanding durable claims."""
        if self.durable_ack and not self.closed:
            self._release_all_claims()
        super().close()

    def _purge(self, queue):
        """Remove all available messages from `queue`.

        Messages with an active claim are not counted and not removed.
        """
        if self.durable_ack:
            return self._purge_durable(queue)
        return self._purge_legacy(queue)

    def _purge_legacy(self, queue):
        """Remove all messages from `queue`."""
        count = 0
        queue_find = '.' + queue + '.msg'

        folder = os.listdir(self.data_folder_in)
        while len(folder) > 0:
            filename = folder.pop()
            try:
                # only purge messages for the requested queue
                if filename.find(queue_find) < 0:
                    continue

                filename = os.path.join(self.data_folder_in, filename)
                os.remove(filename)

                count += 1

            except OSError:
                # we simply ignore its existence, as it was probably
                # processed by another worker
                pass

        return count

    def _purge_durable(self, queue):
        """Remove all claimable messages from `queue`."""
        count = 0
        queue_find = '.' + queue + '.msg'
        for filename in sorted(os.listdir(self.data_folder_in),
                               key=_message_sort_key):
            if filename.find(queue_find) < 0:
                continue
            path = os.path.join(self.data_folder_in, filename)
            try:
                f = open(path, 'rb')
            except FileNotFoundError:
                continue
            try:
                try:
                    lock(f, LOCK_EX | LOCK_NB)
                except BlockingIOError:
                    # actively claimed: must not be purged
                    f.close()
                    continue
                except OSError:
                    f.close()
                    raise
                # release the lock before removing the file: a file still
                # locked by this channel cannot be unlinked on some systems.
                unlock(f)
            finally:
                f.close()
            try:
                os.remove(path)
            except FileNotFoundError:
                # removed in the meantime by another connection
                continue
            count += 1
        return count

    def _size(self, queue):
        """Return the number of claimable messages in `queue`."""
        queue_find = f'.{queue}.msg'
        count = 0
        locked_files = []
        try:
            for filename in os.listdir(self.data_folder_in):
                if filename.find(queue_find) < 0:
                    continue
                if not self.durable_ack:
                    count += 1
                    continue
                path = os.path.join(self.data_folder_in, filename)
                try:
                    f = open(path, 'rb')
                except FileNotFoundError:
                    continue
                try:
                    lock(f, LOCK_EX | LOCK_NB)
                except BlockingIOError:
                    # actively claimed: not available for delivery
                    f.close()
                    continue
                except OSError:
                    f.close()
                    raise
                locked_files.append(f)
                count += 1
        finally:
            for f in locked_files:
                unlock(f)
                f.close()
        return count

    @property
    def transport_options(self):
        return self.connection.client.transport_options

    @cached_property
    def data_folder_in(self):
        return self.transport_options.get('data_folder_in', 'data_in')

    @cached_property
    def data_folder_out(self):
        return self.transport_options.get('data_folder_out', 'data_out')

    @cached_property
    def store_processed(self):
        return self.transport_options.get('store_processed', False)

    @cached_property
    def processed_folder(self):
        return self.transport_options.get('processed_folder', 'processed')

    @property
    def durable_ack(self):
        return self.connection.durable_ack

    @cached_property
    def durable_claims(self):
        # delivery tag -> DurableClaim held by this channel
        return {}

    @property
    def control_folder(self):
        return Path(self.transport_options.get('control_folder', 'control'))


class Transport(virtual.Transport):
    """Filesystem Transport."""

    implements = virtual.Transport.implements.extend(
        asynchronous=False,
        exchange_type=frozenset(['direct', 'topic', 'fanout'])
    )

    Channel = Channel
    # filesystem backend state is global.
    global_state = virtual.BrokerState()
    default_port = 0
    driver_type = 'filesystem'
    driver_name = 'filesystem'

    #: Whether durable acknowledgments are active for this transport.
    durable_ack = False

    def __init__(self, client, **kwargs):
        super().__init__(client, **kwargs)
        self.state = self.global_state

    def establish_connection(self):
        self._configure_durable_ack()
        return super().establish_connection()

    def _configure_durable_ack(self):
        """Validate the ``durable_ack`` option and resolve the queue mode.

        The mode is shared by every connection using the same queue
        directory: an existing marker file enables durable acknowledgments
        even for connections that do not pass the option.  Both configured
        message directories are treated as queue directories (a producer and
        a consumer typically swap ``data_folder_in``/``data_folder_out``).
        """
        options = self.client.transport_options
        durable_ack = options.get('durable_ack', False)
        if not isinstance(durable_ack, bool):
            raise ValueError(
                "transport option 'durable_ack' must be a boolean, "
                f"got {durable_ack!r}"
            )
        if durable_ack and options.get('store_processed', False):
            raise ValueError(
                "transport option 'durable_ack' cannot be enabled together "
                "with 'store_processed'"
            )

        folders = {
            options.get('data_folder_in', 'data_in'),
            options.get('data_folder_out', 'data_out'),
        }
        marker_exists = False
        for folder in folders:
            marker = os.path.join(folder, DURABLE_ACK_MARKER)
            try:
                if os.path.exists(marker):
                    marker_exists = True
            except OSError:
                pass
            if durable_ack:
                try:
                    os.makedirs(folder, exist_ok=True)
                    # atomically create the marker, ignore it if it is
                    # already there (another connection may have created it)
                    fd = os.open(marker,
                                 os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                    os.close(fd)
                except FileExistsError:
                    pass
                except OSError:
                    raise ChannelError(
                        'Cannot write durable acknowledgments marker '
                        f'{marker!r}')
                marker_exists = True

        self.durable_ack = durable_ack or marker_exists

    def driver_version(self):
        return 'N/A'
