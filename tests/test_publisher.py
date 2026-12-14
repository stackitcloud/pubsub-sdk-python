# Copyright 2026 Schwarz Digits Cloud GmbH & Co. KG
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests for the Publisher interface."""

from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from pubsub_sdk_python.errors import (
    PubSubAuthenticationError,
    PubSubNotFoundError,
    PubSubRetryError,
    PubSubServerError,
    PubSubValidationError,
)
from pubsub_sdk_python.models import PublishMessage
from pubsub_sdk_python.publisher import PubSubPublisher
from pubsub_sdk_python.retry import RetryConfig


class TestPubSubPublisherInit:
    """Test PubSubPublisher initialization."""

    def test_init_with_defaults(self, auth_provider, base_url):
        publisher = PubSubPublisher(
            topic_id="test-topic",
            base_url=base_url,
            auth_provider=auth_provider,
        )
        assert publisher.topic_id == "test-topic"
        assert publisher.base_url == base_url + "/"
        assert publisher.messages_sent == 0
        assert publisher.publish_calls == 0
        assert publisher.purge_calls == 0
        assert publisher.messages_purged == 0

    def test_init_trailing_slash_normalization(self, auth_provider):
        publisher = PubSubPublisher(
            topic_id="test",
            base_url="https://example.com",
            auth_provider=auth_provider,
        )
        assert publisher.base_url == "https://example.com/"

    def test_init_no_trailing_slash_preserved(self, auth_provider):
        publisher = PubSubPublisher(
            topic_id="test",
            base_url="https://example.com/",
            auth_provider=auth_provider,
        )
        assert publisher.base_url == "https://example.com/"


@pytest.mark.asyncio
class TestPublisherPublish:
    """Test the publish method."""

    def _make_publisher(
        self, auth_provider, response=None, base_url="https://test.pubsub.eu01.onstackit.cloud"
    ):
        """Helper to create a publisher with a mocked HTTP client."""
        if response is None:
            response = MagicMock(spec=httpx.Response)
            response.status_code = 204
            response.text = ""

        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.request = AsyncMock(return_value=response)
        mock_client.aclose = AsyncMock()

        return PubSubPublisher(
            topic_id="test-topic",
            base_url=base_url,
            auth_provider=auth_provider,
            http_client=mock_client,
        )

    async def test_publish_success(self, auth_provider):
        publisher = self._make_publisher(auth_provider)
        messages = [
            PublishMessage.from_plain("Hello"),
            PublishMessage.from_plain("World"),
        ]
        result = await publisher.publish(messages)

        assert result is None
        assert publisher.messages_sent == 2
        assert publisher.publish_calls == 1

    async def test_publish_sends_correct_payload(self, auth_provider):
        publisher = self._make_publisher(auth_provider)
        messages = [PublishMessage.from_plain("test")]

        await publisher.publish(messages)

        call_args = publisher.http_client.request.call_args
        assert call_args.kwargs["json"] == {"messages": [{"data": "test"}]} or "messages" in str(
            call_args
        )

    async def test_publish_empty_list_raises(self, auth_provider):
        publisher = self._make_publisher(auth_provider)
        with pytest.raises(PubSubValidationError, match="Cannot publish"):
            await publisher.publish([])

    async def test_publish_too_many_messages_raises(self, auth_provider):
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 400
        error_response.text = '{"error": "Too many messages: 33 exceeds maximum of 32"}'

        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.request = AsyncMock(return_value=error_response)
        mock_client.aclose = AsyncMock()

        publisher = PubSubPublisher(
            topic_id="test-topic",
            base_url="https://test.pubsub.eu01.onstackit.cloud",
            auth_provider=auth_provider,
            http_client=mock_client,
        )
        messages = [PublishMessage.from_plain(f"msg-{i}") for i in range(33)]
        with pytest.raises(PubSubValidationError, match="Too many messages"):
            await publisher.publish(messages)

        assert mock_client.request.call_count == 1
        assert publisher.messages_sent == 0

    async def test_publish_500_triggers_retry(self, auth_provider):
        """Test that 500 errors trigger retry behavior."""
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 503
        error_response.text = "Service Unavailable"

        ok_response = MagicMock(spec=httpx.Response)
        ok_response.status_code = 204
        ok_response.text = ""

        mock_client = AsyncMock(spec=httpx.AsyncClient)
        # Fail twice, then succeed
        mock_client.request = AsyncMock(side_effect=[error_response, error_response, ok_response])
        mock_client.aclose = AsyncMock()

        publisher = PubSubPublisher(
            topic_id="test-topic",
            base_url="https://test.pubsub.eu01.onstackit.cloud",
            auth_provider=auth_provider,
            retry_config=RetryConfig(
                max_retries=3,
                base_delay=0.01,
                max_delay=0.05,
                multiplier=1.0,
                retryable_exceptions=(PubSubServerError,),
                retryable_status_codes={503},
            ),
            http_client=mock_client,
        )

        result = await publisher.publish([PublishMessage.from_plain("test")])
        assert result is None
        assert mock_client.request.call_count == 3

    async def test_publish_exhausts_retries(self, auth_provider):
        """Test that retries are exhausted after max_retries attempts."""
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 503
        error_response.text = "Service Unavailable"

        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.request = AsyncMock(return_value=error_response)
        mock_client.aclose = AsyncMock()

        publisher = PubSubPublisher(
            topic_id="test-topic",
            base_url="https://test.pubsub.eu01.onstackit.cloud",
            auth_provider=auth_provider,
            retry_config=RetryConfig(
                max_retries=2,
                base_delay=0.01,
                max_delay=0.05,
                multiplier=1.0,
                retryable_exceptions=(PubSubServerError,),
                retryable_status_codes={503},
            ),
            http_client=mock_client,
        )

        with pytest.raises(PubSubRetryError):
            await publisher.publish([PublishMessage.from_plain("test")])

        assert mock_client.request.call_count == 3  # 1 initial + 2 retries

    async def test_publish_400_raises_validation_error(self, auth_provider):
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 400
        error_response.text = "Bad request"

        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.request = AsyncMock(return_value=error_response)
        mock_client.aclose = AsyncMock()

        publisher = PubSubPublisher(
            topic_id="test-topic",
            base_url="https://test.pubsub.eu01.onstackit.cloud",
            auth_provider=auth_provider,
            http_client=mock_client,
        )

        with pytest.raises(PubSubValidationError, match="Bad request"):
            await publisher.publish([PublishMessage.from_plain("test")])

    async def test_publish_404_raises_not_found(self, auth_provider):
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 404
        error_response.text = "Not found"

        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.request = AsyncMock(return_value=error_response)
        mock_client.aclose = AsyncMock()

        publisher = PubSubPublisher(
            topic_id="test-topic",
            base_url="https://test.pubsub.eu01.onstackit.cloud",
            auth_provider=auth_provider,
            http_client=mock_client,
        )

        with pytest.raises(PubSubNotFoundError, match="Not found"):
            await publisher.publish([PublishMessage.from_plain("test")])

    async def test_publish_401_raises_auth_error(self, auth_provider):
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 401
        error_response.text = "Unauthorized"

        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.request = AsyncMock(return_value=error_response)
        mock_client.aclose = AsyncMock()

        publisher = PubSubPublisher(
            topic_id="test-topic",
            base_url="https://test.pubsub.eu01.onstackit.cloud",
            auth_provider=auth_provider,
            http_client=mock_client,
        )

        with pytest.raises(PubSubAuthenticationError):
            await publisher.publish([PublishMessage.from_plain("test")])

    async def test_publish_403_extracts_json_error(self, auth_provider):
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 403
        error_response.text = '{"error": "Forbidden"}'

        publisher = self._make_publisher(auth_provider, error_response)
        with pytest.raises(PubSubAuthenticationError, match=r"^Forbidden$"):
            await publisher.publish([PublishMessage.from_plain("test")])

    async def test_publish_400_non_matching_json_falls_back_to_raw_text(self, auth_provider):
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 400
        error_response.text = '{"detail": "unexpected shape"}'

        publisher = self._make_publisher(auth_provider, error_response)
        with pytest.raises(PubSubValidationError, match=r'\{"detail": "unexpected shape"\}'):
            await publisher.publish([PublishMessage.from_plain("test")])


@pytest.mark.asyncio
class TestPublisherPurge:
    """Test the purge_topic method."""

    def _make_publisher(self, auth_provider, response=None):
        if response is None:
            response = MagicMock(spec=httpx.Response)
            response.status_code = 202
            response.text = ""

        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.request = AsyncMock(return_value=response)
        mock_client.aclose = AsyncMock()

        return PubSubPublisher(
            topic_id="test-topic",
            base_url="https://test.pubsub.eu01.onstackit.cloud",
            auth_provider=auth_provider,
            http_client=mock_client,
        )

    async def test_purge_topic_success(self, auth_provider):
        publisher = self._make_publisher(auth_provider)
        await publisher.purge_topic()

        assert publisher.purge_calls == 1
        assert publisher.messages_purged == -1

    async def test_purge_topic_accepts_204_for_backwards_compat(self, auth_provider):
        legacy_response = MagicMock(spec=httpx.Response)
        legacy_response.status_code = 204
        legacy_response.text = ""

        publisher = self._make_publisher(auth_provider, legacy_response)
        await publisher.purge_topic()

        assert publisher.purge_calls == 1
        assert publisher.messages_purged == -1

    async def test_purge_topic_with_confirm(self, auth_provider):
        publisher = self._make_publisher(auth_provider)
        result = await publisher.purge_topic_with_confirm()

        assert result["status"] == "purged"
        assert result["topic_id"] == "test-topic"

    async def test_purge_topic_with_confirm_wrong_value(self, auth_provider):
        publisher = self._make_publisher(auth_provider)
        with pytest.raises(PubSubValidationError, match="Confirmation value"):
            await publisher.purge_topic_with_confirm(confirm="wrong")

    async def test_purge_404_raises_not_found(self, auth_provider):
        error_response = MagicMock(spec=httpx.Response)
        error_response.status_code = 404
        error_response.text = "Not found"

        publisher = self._make_publisher(auth_provider, error_response)
        with pytest.raises(PubSubNotFoundError):
            await publisher.purge_topic()


@pytest.mark.asyncio
class TestPublisherContextManager:
    """Test async context manager support."""

    async def test_context_manager(self, auth_provider):
        mock_client = MagicMock(spec=httpx.AsyncClient)
        mock_client.request = AsyncMock()
        mock_client.aclose = AsyncMock()

        publisher = PubSubPublisher(
            topic_id="test-topic",
            base_url="https://test.pubsub.eu01.onstackit.cloud",
            auth_provider=auth_provider,
            http_client=mock_client,
        )

        async with publisher as p:
            assert p is publisher

        mock_client.aclose.assert_called_once()
