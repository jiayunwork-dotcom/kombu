"""HMAC based message authentication.

Messages published with a ``signing_key`` carry an HMAC-SHA256 signature
that authenticates the serialized (pre-compression) body, the
``content_type``, the ``content_encoding`` and the complete set of queue
names the publisher authorized.  Consumers holding the corresponding
``verify_key`` authenticate messages against the name of the queue they
were actually received from.
"""

from __future__ import annotations

import hashlib
import hmac
from typing import TYPE_CHECKING, Any

from .exceptions import MessageAuthenticationError
from .utils.encoding import ensure_bytes

if TYPE_CHECKING:
    from .message import Message

__all__ = (
    'SIGNATURE_HEADER', 'SIGNED_QUEUES_HEADER',
    'sign_message', 'verify_message',
    'validate_signing_key', 'validate_signed_queues',
    'validate_verify_key',
)

#: Header carrying the hex HMAC-SHA256 signature.
SIGNATURE_HEADER = 'x-kombu-message-signature'

#: Header carrying the sorted list of queue names the message was
#: signed for.
SIGNED_QUEUES_HEADER = 'x-kombu-signed-queues'


def validate_signing_key(key: Any) -> bytes:
    """Validate a publisher signing key.

    The key must be a non-empty :class:`bytes` object.
    """
    if not isinstance(key, bytes) or not key:
        raise ValueError(
            'signing_key must be a non-empty bytes object, '
            f'got: {key!r}')
    return key


def validate_signed_queues(names: Any) -> list[str]:
    """Validate the list of authorized queue names.

    Must be a non-empty list of distinct, non-empty strings.
    """
    if (not isinstance(names, list) or not names or
            not all(isinstance(name, str) and name for name in names) or
            len(set(names)) != len(names)):
        raise ValueError(
            'signed_queues must be a non-empty list of distinct, '
            f'non-empty strings, got: {names!r}')
    return list(names)


def validate_verify_key(key: Any) -> bytes | None:
    """Validate a consumer verify key.

    ``None`` disables authentication and keeps the default receive
    behavior; any other value must be a non-empty :class:`bytes` object.
    """
    if key is None:
        return None
    return validate_signing_key(key)


def _feed(mac: hmac.HMAC, data: bytes) -> None:
    # Length-prefixed framing so that fields can't be confused even when
    # they contain arbitrary bytes.
    mac.update(len(data).to_bytes(8, 'big'))
    mac.update(data)


def _digest(key: bytes, body: Any, content_type: str | None,
            content_encoding: str | None,
            queue_names: list[str]) -> str:
    mac = hmac.new(key, digestmod=hashlib.sha256)
    _feed(mac, ensure_bytes(body))
    _feed(mac, (content_type or '').encode('utf-8'))
    _feed(mac, (content_encoding or '').encode('utf-8'))
    for name in sorted(queue_names):
        _feed(mac, name.encode('utf-8'))
    return mac.hexdigest()


def sign_message(key: bytes, body: Any, content_type: str | None,
                 content_encoding: str | None,
                 queue_names: list[str]) -> tuple[str, list[str]]:
    """Sign a published message.

    Returns the ``(signature, queue_names)`` pair to store in the message
    headers.  ``body`` must be the serialized bytes before compression.
    The returned queue names are canonicalized (sorted), as the
    signature authenticates the complete name set regardless of the
    order in which it was provided.
    """
    key = validate_signing_key(key)
    names = sorted(validate_signed_queues(queue_names))
    signature = _digest(
        key, body, content_type, content_encoding, names)
    return signature, names


def verify_message(key: bytes, message: Message,
                   queue_name: str) -> None:
    """Authenticate a received message.

    Arguments:
    ---------
        key (bytes): The verify key of the receiving consumer.
        message (kombu.Message): The received message.  Its body must be
            the decompressed, serialized bytes (i.e. authentication
            happens before deserialization).
        queue_name (str): The name of the queue the message was actually
            received from.  Routing keys and queue names reported by the
            message itself are not trusted.

    Raises
    ------
        kombu.exceptions.MessageAuthenticationError: If the message is
            unsigned, the signature does not match, or it was not signed
            for ``queue_name``.
    """
    headers = message.headers or {}
    signature = headers.get(SIGNATURE_HEADER)
    queue_names = headers.get(SIGNED_QUEUES_HEADER)

    if (not isinstance(signature, str) or not signature or
            not isinstance(queue_names, list) or not queue_names or
            not all(isinstance(name, str) and name
                    for name in queue_names) or
            not isinstance(queue_name, str) or not queue_name):
        raise MessageAuthenticationError(
            'Message is missing a valid signature')

    expected = _digest(
        key, message.body, message.content_type,
        message.content_encoding, queue_names)
    if not hmac.compare_digest(expected, signature):
        raise MessageAuthenticationError(
            'Message signature verification failed')

    # Authorization is decided from the actual recipient queue name,
    # never from data carried by the message itself.
    if queue_name not in queue_names:
        raise MessageAuthenticationError(
            f'Message was not signed for queue {queue_name!r}')
