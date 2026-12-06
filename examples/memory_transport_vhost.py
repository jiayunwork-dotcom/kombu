"""
Examples for the ``isolate_vhost`` transport option of the in-memory
transport.

By default every ``memory`` connection in a process shares one set of
exchanges, bindings, queues and messages.  Enabling ``isolate_vhost``
splits that state by the connection's (non-empty, case-sensitive)
``virtual_host`` so independent test groups can run against the same
process without their messages being delivered to each other.
"""
from __future__ import annotations

from kombu import Connection, Exchange, Queue

media_exchange = Exchange('media', 'direct')
video_queue = Queue('video', exchange=media_exchange, routing_key='video')


def isolated_vhosts_do_not_share_messages():
    # Two connections to the same virtual host share their topology ...
    jobs_a = Connection(
        transport='memory',
        virtual_host='jobs',
        transport_options={'isolate_vhost': True},
    )
    jobs_b = Connection(
        transport='memory',
        virtual_host='jobs',
        transport_options={'isolate_vhost': True},
    )
    # ... while a connection to another virtual host stays isolated.
    billing = Connection(
        transport='memory',
        virtual_host='billing',
        transport_options={'isolate_vhost': True},
    )

    producer = jobs_a.Producer(serializer='json')
    producer.publish(
        {'foo': 'bar'},
        exchange=media_exchange,
        routing_key='video',
        declare=[video_queue],
    )

    assert video_queue(jobs_b).get().payload == {'foo': 'bar'}
    assert video_queue(billing).get() is None

    # Closing a connection keeps the host's topology and queued messages
    # around for the next connection to the same virtual host.
    jobs_a.close()
    jobs_b.close()
    billing.close()


def reset_an_isolated_vhost():
    connection = Connection(
        transport='memory',
        virtual_host='jobs',
        transport_options={'isolate_vhost': True},
    )
    producer = connection.Producer(serializer='json')
    producer.publish(
        {'foo': 'bar'},
        exchange=media_exchange,
        routing_key='video',
        declare=[video_queue],
    )

    # Wipe every exchange, binding, queue and queued message of the
    # 'jobs' virtual host.  Other virtual hosts are unaffected and the
    # call is also allowed before the connection is established.
    assert connection.reset_memory_vhost() is None

    fresh = Connection(
        transport='memory',
        virtual_host='jobs',
        transport_options={'isolate_vhost': True},
    )
    assert video_queue(fresh).get() is None
    fresh.close()


if __name__ == '__main__':
    isolated_vhosts_do_not_share_messages()
    reset_an_isolated_vhost()
    print('memory virtual host examples completed')
