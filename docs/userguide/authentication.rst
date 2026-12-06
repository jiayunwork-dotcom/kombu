.. _guide-authentication:

========================
 Message authentication
========================

A fanout exchange delivers a copy of every message to every bound queue.
Message authentication lets a publisher sign a message for an explicit
set of queues, so an application only accepts it from a queue the
publisher authorized -- even when every recipient holds the same key.

Signatures use HMAC with SHA-256 and authenticate the serialized
message body (before compression), the ``content_type``, the
``content_encoding`` and the complete, case-sensitive set of authorized
queue names.  The actual recipient queue name is used when verifying,
never the routing key or any queue name reported by the message itself.

.. _authentication-publish:

Publishing signed messages
===========================

Pass ``signing_key`` and ``signed_queues`` together to
:meth:`~kombu.Producer.publish`.  The key must be a non-empty
:class:`bytes` object and the queue list a non-empty list of distinct,
non-empty strings:

.. code-block:: pycon

    >>> signing_key = b'shared-secret'
    >>> producer.publish(
    ...     {'hello': 'world'},
    ...     exchange=fanout,
    ...     signing_key=signing_key,
    ...     signed_queues=['events.us', 'events.eu'],
    ...     declare=[queue_us, queue_eu],
    ... )

The signature and the canonical queue set travel in the message
headers.  Omitting both arguments publishes an ordinary, unsigned
message.  Supplying only one of them, or invalid values, raises
:exc:`ValueError` and nothing is published.

When ``retry=True`` is used, the body, content metadata and signature
of a publish are computed once, so every retry of the same publish is
identical.

.. _authentication-consume:

Subscribing with verification
=============================

Create the :class:`~kombu.Consumer` with a ``verify_key``:

.. code-block:: pycon

    >>> with Consumer(
    ...     connection,
    ...     queues=[queue_us],
    ...     verify_key=signing_key,
    ...     callbacks=[handle_event],
    ... ) as consumer:
    ...     connection.drain_events()

Unsigned messages, messages whose signature does not match, and
messages that were not signed for the receiving queue all raise
:class:`~kombu.exceptions.MessageAuthenticationError`.  The check runs
before the body is deserialized and before ``on_message`` or any
regular callback is invoked.  When ``on_decode_error`` is set the error
is handed to it once; otherwise it is raised.

Omitting ``verify_key`` (or passing ``None``) keeps the default receive
behavior, so unsigned messages continue to work.

.. _authentication-get:

Polling a queue with verification
=================================

A synchronous :meth:`~kombu.Queue.get` accepts the same key:

.. code-block:: pycon

    >>> message = queue_us.get(verify_key=signing_key)
    >>> if message is not None:
    ...     event = message.payload  # authenticated and decoded

Failures raise :class:`~kombu.exceptions.MessageAuthenticationError`
directly, while an empty queue still returns :const:`None`.  The
:class:`~kombu.simple.SimpleQueue` interface accepts ``verify_key`` on
``get()`` and ``get_nowait()`` as well.

Redelivery
==========

Authentication only depends on the message headers and the queue the
message is received from.  A message taken from an authorized queue and
requeued verifies again when the same authorized queue receives it,
while a queue outside the signed set keeps rejecting it.
