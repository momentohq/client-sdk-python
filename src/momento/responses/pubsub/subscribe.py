from __future__ import annotations

import asyncio
import threading
from abc import ABC
from concurrent.futures._base import CancelledError
from typing import Callable, Optional, Union

import grpc
from grpc._channel import _MultiThreadedRendezvous
from grpc.aio._interceptor import InterceptedUnaryStreamCall
from momento_wire_types import cachepubsub_pb2

from ... import logs
from ...errors import MomentoErrorCode, SdkException, convert_error
from ...internal.services import Service
from ..mixins import ErrorResponseMixin
from ..response import PubsubResponse
from .subscription_item import TopicSubscriptionItem, TopicSubscriptionItemResponse


class TopicSubscribeResponse(PubsubResponse):
    """Parent response type for a topic `publish` request.

    Its subtypes are:
    - `TopicSubscribe.Subscription`
    - `TopicSubscribe.SubscriptionAsync`
    - `TopicSubscribe.Error`

    Both the ``Subscription` and the `SubscriptionAsync` response subtypes are
    iterators that yield subscription items.
    """


class TopicSubscribe(ABC):
    """Groups all `TopicSubscribeResponse` derived types under a common namespace."""

    class SubscriptionBase(TopicSubscribeResponse):
        """Base class for common logic shared between async and synchronous subscriptions."""

        _logger = logs.logger
        _last_known_sequence_number: Optional[int] = None
        _last_known_sequence_page: Optional[int] = None
        _client_stream: Union[InterceptedUnaryStreamCall, _MultiThreadedRendezvous]
        _decrement_stream_count: Callable[[], None]
        _decremented = False
        _ended = False

        def _release_stream(self) -> None:
            if not self._decremented:
                self._decremented = True
                self._decrement_stream_count()

        def _end_with_error(self, e: BaseException) -> TopicSubscriptionItemResponse:
            """Marks the subscription as over and returns the error to hand to the caller.

            A gRPC stream can't be read again once a read fails, so the iterator stops after this item.
            The stream is cancelled as well, because some read failures leave it open on the server.
            """
            self._logger.debug(f"Subscription stream ended: {type(e)}")
            self._ended = True
            self._release_stream()
            self._client_stream.cancel()  # type: ignore[misc]
            if isinstance(e, Exception) and not isinstance(e, (CancelledError, StopIteration, StopAsyncIteration)):
                return TopicSubscriptionItem.Error(convert_error(e, Service.TOPICS))
            err = SdkException(
                f"Client subscription has been cancelled by {type(e)}",
                MomentoErrorCode.CANCELLED_ERROR,
                Service.TOPICS,
                message_wrapper="Error reading item from topic subscription",
            )
            return TopicSubscriptionItem.Error(err)

        def _process_result(self, result: cachepubsub_pb2._SubscriptionItem) -> Optional[TopicSubscriptionItemResponse]:
            msg_type: str = result.WhichOneof("kind")
            if msg_type == "item":
                self._last_known_sequence_number = result.item.topic_sequence_number
                self._last_known_sequence_page = result.item.sequence_page
                value = result.item.value
                value_type: str = value.WhichOneof("kind")
                if value_type == "text":
                    return TopicSubscriptionItem.Text(
                        value.text, self._last_known_sequence_number, self._last_known_sequence_page
                    )
                elif value_type == "binary":
                    return TopicSubscriptionItem.Binary(
                        value.binary, self._last_known_sequence_number, self._last_known_sequence_page
                    )
                else:
                    err = SdkException(
                        f"Could not find matching TopicSubscriptionItem response for type: {value_type}",
                        MomentoErrorCode.UNKNOWN_ERROR,
                        Service.TOPICS,
                        message_wrapper="Error reading item from topic subscription",
                    )
                    return TopicSubscriptionItem.Error(err)
            elif msg_type == "heartbeat":
                self._logger.debug("client stream received heartbeat")
                return None
            elif msg_type == "discontinuity":
                self._logger.debug("client stream received discontinuity")
                return None
            self._logger.debug(f"client stream received unknown type: {msg_type}")
            return None

    class SubscriptionAsync(SubscriptionBase):
        """Provides the async version of a topic subscription."""

        def __init__(
            self,
            cache_name: str,
            topic_name: str,
            client_stream: InterceptedUnaryStreamCall,
            decrement_stream_count_method: Callable[[], None],
        ):
            self._cache_name = cache_name
            self._topic_name = topic_name
            self._client_stream = client_stream  # type: ignore[misc]
            self._decrement_stream_count = decrement_stream_count_method
            # gRPC allows one read at a time, so tasks that share this subscription take turns.
            self._read_lock = asyncio.Lock()
            self._pending_read: Optional[asyncio.Task[Optional[cachepubsub_pb2._SubscriptionItem]]] = None

        def __aiter__(self) -> TopicSubscribe.SubscriptionAsync:
            return self

        def __del__(self) -> None:
            self._release_stream()

        def unsubscribe(self) -> None:
            self._release_stream()
            self._client_stream.cancel()  # type: ignore[misc]

        async def _wait_for_read(self) -> asyncio.Task[Optional[cachepubsub_pb2._SubscriptionItem]]:
            """Waits for the next read to finish, and raises CancelledError only if the caller is cancelled.

            A gRPC read also raises CancelledError when the stream is cancelled. Reading in a separate task
            keeps the two apart: a cancelled stream only shows up in the result of the returned task.
            """
            if self._pending_read is None:
                self._pending_read = asyncio.create_task(self._client_stream.read())  # type: ignore[misc]
            read = self._pending_read
            try:
                await asyncio.wait([read])
            except asyncio.CancelledError:
                # The read stays pending, so that a later call picks up its outcome instead of overlapping with it.
                self._release_stream()
                self._client_stream.cancel()  # type: ignore[misc]
                raise
            self._pending_read = None
            return read

        async def __anext__(self) -> TopicSubscriptionItemResponse:
            """Retrieves the next published item from the subscription.

            The item method returns a response object that is resolved to a type-safe object
            of one of the following:

            - TopicSubscriptionItem.Text
            - TopicSubscriptionItem.Binary
            - TopicSubscriptionItem.Error

            If the stream ends or fails, an error is returned once and then iteration stops. Subscribe
            again to keep receiving items. Cancelling a task while it waits here also ends the subscription.

            Pattern matching can be used to operate on the appropriate subtype.
            For example, in python 3.10+ if you're receiving a subscription item::

                async for response in subscription:
                    match response:
                        case TopicSubscriptionItem.Text():
                            return response.value
                        case TopicSubscriptionItem.Binary():
                            return response.value
                        case TopicSubscriptionItem.Error():
                            ...there was an error retrieving the item...

            or equivalently in earlier versions of python::

                async for response in subscription:
                    if isinstance(response, TopicSubscriptionItem.Text):
                        return response.value
                    elif isinstance(response, TopicSubscriptionItem.Binary):
                        return response.value
                    elif isinstance(response, TopicSubscriptionItem.Error):
                        ...there was an error retrieving the item...
            """
            async with self._read_lock:
                while not self._ended:
                    read = await self._wait_for_read()
                    try:
                        result = read.result()
                        if result is grpc.aio.EOF:  # type: ignore[misc]
                            raise StopAsyncIteration
                    except (Exception, asyncio.CancelledError) as e:
                        # TODO: attempt reconnect
                        return self._end_with_error(e)
                    if result is None:
                        # grpc.aio returns None for a message it can't deserialize; the stream is still readable.
                        self._logger.warning("Skipping a topic subscription message that could not be deserialized")
                        continue
                    item = self._process_result(result)
                    # if item is null, we've received a heartbeat or discontinuity and should continue
                    if item is not None:
                        return item
            raise StopAsyncIteration

    class Subscription(SubscriptionBase):
        """Provides the synchronous version of a topic subscription."""

        def __init__(
            self,
            cache_name: str,
            topic_name: str,
            client_stream: _MultiThreadedRendezvous,
            decrement_stream_count_method: Callable[[], None],
        ):
            self._cache_name = cache_name
            self._topic_name = topic_name
            self._client_stream = client_stream  # type: ignore[misc]
            self._decrement_stream_count = decrement_stream_count_method
            # gRPC allows one read at a time, so threads that share this subscription take turns.
            # unsubscribe must not take this lock: it has to be able to interrupt a blocked read.
            self._read_lock = threading.Lock()

        def __iter__(self) -> TopicSubscribe.Subscription:
            return self

        def __del__(self) -> None:
            self._release_stream()

        def unsubscribe(self) -> None:
            self._release_stream()
            self._client_stream.cancel()  # type: ignore[misc]

        def __next__(self) -> TopicSubscriptionItemResponse:
            """Retrieves the next published item from the subscription.

            The item method returns a response object that is resolved to a type-safe object
            of one of the following:

            - TopicSubscriptionItem.Text
            - TopicSubscriptionItem.Binary
            - TopicSubscriptionItem.Error

            If the stream ends or fails, an error is returned once and then iteration stops. Subscribe
            again to keep receiving items.

            Pattern matching can be used to operate on the appropriate subtype.
            For example, in python 3.10+ if you're receiving a subscription item::

                for response in subscription:
                    match response:
                        case TopicSubscriptionItem.Text():
                            return response.value
                        case TopicSubscriptionItem.Binary():
                            return response.value
                        case TopicSubscriptionItem.Error():
                            ...there was an error retrieving the item...

            or equivalently in earlier versions of python::

                for response in subscription:
                    if isinstance(response, TopicSubscriptionItem.Text):
                        return response.value
                    elif isinstance(response, TopicSubscriptionItem.Binary):
                        return response.value
                    elif isinstance(response, TopicSubscriptionItem.Error):
                        ...there was an error retrieving the item...
            """
            with self._read_lock:
                while not self._ended:
                    try:
                        result: cachepubsub_pb2._SubscriptionItem = self._client_stream.next()  # type: ignore[misc]
                    except Exception as e:
                        # TODO: attempt reconnect
                        return self._end_with_error(e)
                    item = self._process_result(result)
                    # if item is null, we've received a heartbeat or discontinuity and should continue
                    if item is not None:
                        return item
            raise StopIteration

    class Error(TopicSubscribeResponse, ErrorResponseMixin):
        """Contains information about an error returned from a request.

        This includes:
        - `error_code`: `MomentoErrorCode` value for the error.
        - `message`: a detailed error message.
        """
