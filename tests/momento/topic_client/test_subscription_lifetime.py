"""Tests of subscription lifetime against an in-process server, so no Momento service is needed."""
from __future__ import annotations

import asyncio
import threading
import time
from concurrent import futures
from datetime import timedelta
from typing import Iterator, List

import grpc
import pytest
from momento import CredentialProvider, TopicClient, TopicClientAsync, TopicConfigurations
from momento.errors import MomentoErrorCode
from momento.responses import TopicSubscribe, TopicSubscriptionItem
from momento_wire_types import cachepubsub_pb2 as pubsub_pb
from momento_wire_types import cachepubsub_pb2_grpc as pubsub_grpc

CLIENT_TIMEOUT = timedelta(milliseconds=500)
CONFIGURATION = TopicConfigurations.Default.latest().with_client_timeout(CLIENT_TIMEOUT)
NUM_ITEMS = 6
ITEM_INTERVAL_SECONDS = 0.25  # the last item arrives at 1.5 seconds, well past the client timeout
UNDECODABLE = b"\xff\xff\xff"


class _FakePubsub(pubsub_grpc.PubsubServicer):
    """The topic name selects how the stream behaves after NUM_ITEMS items."""

    def __init__(self) -> None:
        self.stop = threading.Event()
        self.stream_closed = threading.Event()

    def Subscribe(
        self, request: pubsub_pb._SubscriptionRequest, context: grpc.ServicerContext
    ) -> Iterator[pubsub_pb._SubscriptionItem]:
        if request.topic == "silent":
            self.stop.wait(5)
            return
        yield pubsub_pb._SubscriptionItem(heartbeat=pubsub_pb._Heartbeat())
        if request.topic == "garbled then idle":
            context.add_callback(self.stream_closed.set)
            yield UNDECODABLE  # type: ignore[misc]
            yield pubsub_pb._SubscriptionItem(item=pubsub_pb._TopicItem(value=pubsub_pb._TopicValue(text="1")))
        if request.topic in ("idle", "garbled then idle"):
            while context.is_active() and not self.stop.wait(0.05):
                pass
            return
        for i in range(1, NUM_ITEMS + 1):
            time.sleep(ITEM_INTERVAL_SECONDS)
            if request.topic == "garbled" and i == 2:
                yield UNDECODABLE  # type: ignore[misc]
            value = pubsub_pb._TopicValue(text=str(i))
            yield pubsub_pb._SubscriptionItem(item=pubsub_pb._TopicItem(topic_sequence_number=i, value=value))
        if request.topic == "fails":
            context.abort(grpc.StatusCode.UNAVAILABLE, "going away")


def _serialize(message: object) -> bytes:
    return message if isinstance(message, bytes) else message.SerializeToString()  # type: ignore[attr-defined]


@pytest.fixture
def servicer() -> _FakePubsub:
    return _FakePubsub()


@pytest.fixture
def provider(servicer: _FakePubsub) -> Iterator[CredentialProvider]:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    # Registered by hand instead of with the generated helper so that the server can send undecodable bytes.
    subscribe_handler = grpc.unary_stream_rpc_method_handler(
        servicer.Subscribe,
        request_deserializer=pubsub_pb._SubscriptionRequest.FromString,
        response_serializer=_serialize,
    )
    server.add_generic_rpc_handlers(
        (grpc.method_handlers_generic_handler("cache_client.pubsub.Pubsub", {"Subscribe": subscribe_handler}),)
    )
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    yield CredentialProvider.for_momento_local("127.0.0.1", port)
    servicer.stop.set()
    server.stop(None)


EXPECTED_VALUES = [str(i) for i in range(1, NUM_ITEMS + 1)]
END_CASES = [("fails", MomentoErrorCode.SERVER_UNAVAILABLE), ("closes", MomentoErrorCode.CANCELLED_ERROR)]


@pytest.mark.timeout(10)
@pytest.mark.parametrize("topic, error_code", END_CASES)
def test_subscription_outlives_client_timeout_then_ends_with_one_error(
    provider: CredentialProvider, topic: str, error_code: MomentoErrorCode
) -> None:
    with TopicClient(CONFIGURATION, provider) as client:
        subscription = client.subscribe("cache", topic)
        assert isinstance(subscription, TopicSubscribe.Subscription)
        items = list(subscription)

    assert [i.value for i in items if isinstance(i, TopicSubscriptionItem.Text)] == EXPECTED_VALUES
    assert len(items) == NUM_ITEMS + 1
    assert isinstance(items[-1], TopicSubscriptionItem.Error)
    assert items[-1].error_code == error_code


@pytest.mark.timeout(10)
@pytest.mark.parametrize("topic, error_code", END_CASES)
async def test_subscription_outlives_client_timeout_then_ends_with_one_error_async(
    provider: CredentialProvider, topic: str, error_code: MomentoErrorCode
) -> None:
    async with TopicClientAsync(CONFIGURATION, provider) as client:
        subscription = await client.subscribe("cache", topic)
        assert isinstance(subscription, TopicSubscribe.SubscriptionAsync)
        items = [item async for item in subscription]

    assert [i.value for i in items if isinstance(i, TopicSubscriptionItem.Text)] == EXPECTED_VALUES
    assert len(items) == NUM_ITEMS + 1
    assert isinstance(items[-1], TopicSubscriptionItem.Error)
    assert items[-1].error_code == error_code


@pytest.mark.timeout(10)
def test_subscribe_times_out_without_first_heartbeat(provider: CredentialProvider) -> None:
    with TopicClient(CONFIGURATION, provider) as client:
        start = time.monotonic()
        response = client.subscribe("cache", "silent")
        assert time.monotonic() - start < 2
        assert isinstance(response, TopicSubscribe.Error)
        assert response.error_code == MomentoErrorCode.TIMEOUT_ERROR
        assert client._pubsub_client._stream_managers[0]._active_streams_count == 0


@pytest.mark.timeout(10)
async def test_subscribe_times_out_without_first_heartbeat_async(provider: CredentialProvider) -> None:
    async with TopicClientAsync(CONFIGURATION, provider) as client:
        start = time.monotonic()
        response = await client.subscribe("cache", "silent")
        assert time.monotonic() - start < 2
        assert isinstance(response, TopicSubscribe.Error)
        assert response.error_code == MomentoErrorCode.TIMEOUT_ERROR
        assert client._pubsub_client._stream_managers[0]._active_streams_count == 0


@pytest.mark.timeout(10)
def test_unsubscribe_ends_a_blocked_iterator(provider: CredentialProvider) -> None:
    with TopicClient(CONFIGURATION, provider) as client:
        subscription = client.subscribe("cache", "idle")
        assert isinstance(subscription, TopicSubscribe.Subscription)
        threading.Timer(0.2, subscription.unsubscribe).start()
        items = list(subscription)

    assert len(items) == 1
    assert isinstance(items[0], TopicSubscriptionItem.Error)
    assert items[0].error_code == MomentoErrorCode.CANCELLED_ERROR


@pytest.mark.timeout(10)
async def test_undecodable_message_is_skipped_async(provider: CredentialProvider) -> None:
    async with TopicClientAsync(CONFIGURATION, provider) as client:
        subscription = await client.subscribe("cache", "garbled")
        assert isinstance(subscription, TopicSubscribe.SubscriptionAsync)
        items = [item async for item in subscription]

    assert [i.value for i in items if isinstance(i, TopicSubscriptionItem.Text)] == EXPECTED_VALUES
    assert len(items) == NUM_ITEMS + 1


@pytest.mark.timeout(10)
def test_undecodable_message_is_skipped(provider: CredentialProvider) -> None:
    with TopicClient(CONFIGURATION, provider) as client:
        subscription = client.subscribe("cache", "garbled")
        assert isinstance(subscription, TopicSubscribe.Subscription)
        items = list(subscription)

    assert [i.value for i in items if isinstance(i, TopicSubscriptionItem.Text)] == EXPECTED_VALUES
    assert len(items) == NUM_ITEMS + 1


@pytest.mark.timeout(10)
def test_unsubscribe_closes_the_stream_after_an_undecodable_message(
    servicer: _FakePubsub, provider: CredentialProvider
) -> None:
    with TopicClient(CONFIGURATION, provider) as client:
        subscription = client.subscribe("cache", "garbled then idle")
        assert isinstance(subscription, TopicSubscribe.Subscription)
        item = next(subscription)
        assert isinstance(item, TopicSubscriptionItem.Text)
        assert not servicer.stream_closed.is_set()
        subscription.unsubscribe()
        assert servicer.stream_closed.wait(2)


def _assert_shared_stream_delivered_everything_once(received: List[object]) -> None:
    values = [i.value for i in received if isinstance(i, TopicSubscriptionItem.Text)]
    assert sorted(values) == EXPECTED_VALUES
    assert len([i for i in received if isinstance(i, TopicSubscriptionItem.Error)]) == 1


@pytest.mark.timeout(10)
def test_threads_can_share_a_subscription(provider: CredentialProvider) -> None:
    received: List[object] = []
    with TopicClient(CONFIGURATION, provider) as client:
        subscription = client.subscribe("cache", "closes")
        assert isinstance(subscription, TopicSubscribe.Subscription)
        threads = [threading.Thread(target=lambda: received.extend(subscription), daemon=True) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
        assert not any(thread.is_alive() for thread in threads)

    _assert_shared_stream_delivered_everything_once(received)


@pytest.mark.timeout(10)
async def test_tasks_can_share_a_subscription_async(provider: CredentialProvider) -> None:
    received: List[object] = []
    async with TopicClientAsync(CONFIGURATION, provider) as client:
        subscription = await client.subscribe("cache", "closes")
        assert isinstance(subscription, TopicSubscribe.SubscriptionAsync)

        async def consume() -> None:
            async for item in subscription:
                received.append(item)

        await asyncio.wait_for(asyncio.gather(consume(), consume()), 5)

    _assert_shared_stream_delivered_everything_once(received)


@pytest.mark.timeout(10)
def test_failed_read_cancels_the_stream(provider: CredentialProvider, monkeypatch: pytest.MonkeyPatch) -> None:
    with TopicClient(CONFIGURATION, provider) as client:
        subscription = client.subscribe("cache", "idle")
        assert isinstance(subscription, TopicSubscribe.Subscription)
        stream = subscription._client_stream

        def fail() -> None:
            raise ValueError("local read failure")

        monkeypatch.setattr(stream, "next", fail)
        items = list(subscription)

        assert len(items) == 1
        assert isinstance(items[0], TopicSubscriptionItem.Error)
        assert stream.cancelled()
        assert client._pubsub_client._stream_managers[0]._active_streams_count == 0


@pytest.mark.timeout(10)
async def test_unsubscribe_ends_a_blocked_iterator_async(provider: CredentialProvider) -> None:
    async with TopicClientAsync(CONFIGURATION, provider) as client:
        subscription = await client.subscribe("cache", "idle")
        assert isinstance(subscription, TopicSubscribe.SubscriptionAsync)
        asyncio.get_running_loop().call_later(0.2, subscription.unsubscribe)
        items = [item async for item in subscription]

    assert len(items) == 1
    assert isinstance(items[0], TopicSubscriptionItem.Error)
    assert items[0].error_code == MomentoErrorCode.CANCELLED_ERROR


@pytest.mark.timeout(10)
async def test_closing_the_client_ends_a_blocked_iterator_async(provider: CredentialProvider) -> None:
    async with TopicClientAsync(CONFIGURATION, provider) as client:
        subscription = await client.subscribe("cache", "idle")
        assert isinstance(subscription, TopicSubscribe.SubscriptionAsync)

        async def consume() -> List[object]:
            return [item async for item in subscription]

        task = asyncio.create_task(consume())
        await asyncio.sleep(0.2)
    items = await task

    assert len(items) == 1
    assert isinstance(items[0], TopicSubscriptionItem.Error)
    assert items[0].error_code == MomentoErrorCode.CANCELLED_ERROR
    assert client._pubsub_client._stream_managers[0]._active_streams_count == 0


@pytest.mark.timeout(10)
@pytest.mark.parametrize("unsubscribe_first", [False, True])
async def test_cancelling_the_consumer_task_propagates_and_releases_the_stream_async(
    provider: CredentialProvider, unsubscribe_first: bool
) -> None:
    async with TopicClientAsync(CONFIGURATION, provider) as client:
        subscription = await client.subscribe("cache", "idle")
        assert isinstance(subscription, TopicSubscribe.SubscriptionAsync)

        async def consume() -> None:
            async for _ in subscription:
                pass

        task = asyncio.create_task(consume())
        await asyncio.sleep(0.2)
        if unsubscribe_first:
            subscription.unsubscribe()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert client._pubsub_client._stream_managers[0]._active_streams_count == 0
        assert subscription._client_stream.cancelled()

        # The stream went down with the read, so anyone still reading is told once.
        items = [item async for item in subscription]
        assert len(items) == 1
        assert isinstance(items[0], TopicSubscriptionItem.Error)
        assert items[0].error_code == MomentoErrorCode.CANCELLED_ERROR
        assert client._pubsub_client._stream_managers[0]._active_streams_count == 0
