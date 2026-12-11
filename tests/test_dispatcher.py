from __future__ import annotations

import asyncio
import contextlib
import json

import pytest
import requests

from vulcano_telemetry.core_sqs import QueueMessage
from vulcano_telemetry.dispatcher import Dispatcher, dispatch_webhook
from vulcano_telemetry.exceptions import SQSConnectionError, WebhookDeliveryError
from vulcano_telemetry.webhook_crypto import verify_signature

from .conftest import TEST_SECRET


class FakeSQS:
    def __init__(self, body: str, *, delete_error: Exception | None = None) -> None:
        self.message = QueueMessage("message-1", "receipt-1", body, "vulcano-events-queue")
        self.deleted: list[tuple[str, str | None]] = []
        self.delete_error = delete_error
        self.delete_attempts = 0

    def receive_events(self) -> list[QueueMessage]:
        return [self.message]

    def delete_event(self, receipt_handle: str, *, queue_name: str | None = None) -> None:
        self.delete_attempts += 1
        if self.delete_error is not None:
            raise self.delete_error
        self.deleted.append((receipt_handle, queue_name))


class FakeBatchSQS:
    def __init__(self, messages: list[QueueMessage]) -> None:
        self.messages = messages
        self.deleted: list[tuple[str, str | None]] = []
        self.delete_attempts = 0

    def receive_events(self) -> list[QueueMessage]:
        return self.messages

    def delete_event(self, receipt_handle: str, *, queue_name: str | None = None) -> None:
        self.delete_attempts += 1
        self.deleted.append((receipt_handle, queue_name))


class FakeResponse:
    def __init__(self, status_code: int, *, fail: bool = False) -> None:
        self.status_code = status_code
        self.fail = fail

    def raise_for_status(self) -> None:
        if self.fail:
            response = requests.Response()
            response.status_code = self.status_code
            raise requests.HTTPError("destination unavailable", response=response)


class FakeHTTPClient:
    def __init__(
        self,
        *,
        fail: bool = False,
        status_code: int | None = None,
        raise_timeout: bool = False,
    ) -> None:
        self.fail = fail
        self.status_code = status_code
        self.raise_timeout = raise_timeout
        self.arguments: tuple[str, dict[str, str], bytes] | None = None
        self.allow_redirects: bool | None = None
        self.post_count = 0

    def post(
        self,
        url: str,
        *,
        data: bytes,
        headers: dict[str, str],
        timeout: tuple[float, float],
        allow_redirects: bool,
    ) -> FakeResponse:
        self.post_count += 1
        if self.raise_timeout:
            raise requests.Timeout("destination timed out")
        self.arguments = (url, headers, data)
        self.allow_redirects = allow_redirects
        status_code = (
            self.status_code
            if self.status_code is not None
            else (503 if self.fail else 202)
        )
        return FakeResponse(status_code, fail=self.fail)


def test_deletes_only_after_successful_delivery(event_body: bytes) -> None:
    sqs = FakeSQS(event_body.decode("utf-8"))
    http_client = FakeHTTPClient()
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=http_client.post,
    )

    asyncio.run(dispatcher.process_message(sqs.message))

    assert sqs.deleted == [("receipt-1", "vulcano-events-queue")]
    assert http_client.arguments is not None
    url, headers, body = http_client.arguments
    assert url == "https://collector.example/webhook"
    assert body == event_body
    assert headers["X-Trace-Id"] == "trace-1"
    assert http_client.allow_redirects is False
    assert verify_signature(TEST_SECRET, headers["X-Webhook-Signature"], body) is True


def test_keeps_message_undeleted_when_destination_fails(event_body: bytes) -> None:
    sqs = FakeSQS(event_body.decode("utf-8"))
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=FakeHTTPClient(fail=True).post,
    )

    with pytest.raises(WebhookDeliveryError):
        asyncio.run(dispatcher.process_message(sqs.message))

    assert sqs.deleted == []


def test_does_not_delete_a_redirect_response(event_body: bytes) -> None:
    sqs = FakeSQS(event_body.decode("utf-8"))
    http_client = FakeHTTPClient(status_code=302)
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=http_client.post,
    )

    with pytest.raises(WebhookDeliveryError):
        asyncio.run(dispatcher.process_message(sqs.message))

    assert http_client.allow_redirects is False
    assert sqs.deleted == []


def test_delete_failure_does_not_fail_the_successful_delivery(event_body: bytes) -> None:
    sqs = FakeSQS(
        event_body.decode("utf-8"),
        delete_error=SQSConnectionError("delete unavailable"),
    )
    http_client = FakeHTTPClient()
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=http_client.post,
    )

    event = asyncio.run(dispatcher.process_message(sqs.message))

    assert event.event_id == "evt-1"
    assert http_client.post_count == 1
    assert sqs.delete_attempts == 1
    assert sqs.deleted == []


def test_destination_timeout_becomes_delivery_error(event_body: bytes) -> None:
    sqs = FakeSQS(event_body.decode("utf-8"))
    http_client = FakeHTTPClient(raise_timeout=True)
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=http_client.post,
    )

    with pytest.raises(WebhookDeliveryError) as caught:
        asyncio.run(dispatcher.process_message(sqs.message))

    assert isinstance(caught.value.__cause__, requests.Timeout)
    assert sqs.delete_attempts == 0
    assert sqs.deleted == []


def test_batch_failure_does_not_retry_or_delete(event_body: bytes) -> None:
    sqs = FakeSQS(event_body.decode("utf-8"))
    http_client = FakeHTTPClient(fail=True)
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=http_client.post,
    )

    asyncio.run(dispatcher.process_batch([sqs.message]))

    assert http_client.post_count == 1
    assert sqs.delete_attempts == 0
    assert sqs.deleted == []


def test_empty_poll_returns_false_without_http_or_delete() -> None:
    sqs = FakeBatchSQS([])
    http_client = FakeHTTPClient()
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=http_client.post,
    )

    received = asyncio.run(dispatcher.process_next())

    assert received is False
    assert http_client.post_count == 0
    assert sqs.delete_attempts == 0
    assert sqs.deleted == []


def test_empty_batch_is_a_noop() -> None:
    sqs = FakeBatchSQS([])
    http_client = FakeHTTPClient()
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=http_client.post,
    )

    result = asyncio.run(dispatcher.process_batch([]))

    assert result is None
    assert http_client.post_count == 0
    assert sqs.delete_attempts == 0
    assert sqs.deleted == []


def test_mixed_batch_delivers_valid_message_and_keeps_corrupted_one(
    event_body: bytes,
) -> None:
    valid_message = QueueMessage(
        "message-valid",
        "receipt-valid",
        event_body.decode("utf-8"),
        "vulcano-events-queue",
    )
    corrupted_message = QueueMessage(
        "message-corrupted",
        "receipt-corrupted",
        "not-json",
        "vulcano-events-queue",
    )
    sqs = FakeBatchSQS([valid_message, corrupted_message])
    http_client = FakeHTTPClient()
    dispatcher = Dispatcher(
        sqs=sqs,
        destination_url="https://collector.example/webhook",
        secret=TEST_SECRET,
        http_post=http_client.post,
    )

    asyncio.run(dispatcher.process_batch([valid_message, corrupted_message]))

    assert http_client.post_count == 1
    assert http_client.arguments is not None
    assert http_client.arguments[2] == event_body
    assert sqs.delete_attempts == 1
    assert sqs.deleted == [("receipt-valid", "vulcano-events-queue")]


def _capture_post() -> tuple[dict[str, object], object]:
    captured: dict[str, object] = {}

    def fake_post(
        url: str,
        *,
        data: bytes,
        headers: dict[str, str],
        timeout: tuple[float, float],
        allow_redirects: bool,
    ) -> FakeResponse:
        captured.update(
            url=url,
            data=data,
            headers=headers,
            timeout=timeout,
            allow_redirects=allow_redirects,
        )
        return FakeResponse(202)

    return captured, fake_post


def test_dispatch_webhook_signs_exact_serialized_bytes() -> None:
    captured, fake_post = _capture_post()
    payload = {"amount": 350.0, "status": "COMPLETED"}

    response = dispatch_webhook(
        "https://collector.example/webhook",
        TEST_SECRET,
        payload,
        trace_id="trace-9",
        http_post=fake_post,
    )

    assert response.status_code == 202
    expected_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    assert captured["url"] == "https://collector.example/webhook"
    assert captured["data"] == expected_bytes
    assert captured["allow_redirects"] is False
    assert captured["timeout"] == (3.0, 10.0)
    headers = captured["headers"]
    assert headers["Content-Type"] == "application/json"
    assert headers["X-Trace-Id"] == "trace-9"
    assert verify_signature(TEST_SECRET, headers["X-Webhook-Signature"], expected_bytes) is True


def test_dispatch_webhook_omits_trace_header_when_not_supplied() -> None:
    captured, fake_post = _capture_post()

    dispatch_webhook(
        "https://collector.example/webhook",
        TEST_SECRET,
        {"event_id": "evt-1"},
        http_post=fake_post,
    )

    headers = captured["headers"]
    assert isinstance(headers, dict)
    assert "X-Trace-Id" not in headers
    assert "X-Webhook-Signature" in headers


def test_dispatch_webhook_rejects_non_http_urls() -> None:
    _, fake_post = _capture_post()

    with pytest.raises(ValueError):
        dispatch_webhook(
            "ftp://collector.example/webhook",
            TEST_SECRET,
            {"event_id": "evt-1"},
            http_post=fake_post,
        )


class ScriptedReceiveSQS:
    """Devuelve resultados según un guion: 'fail' lanza, 'empty' retorna sin mensajes."""

    def __init__(self, script: list[str]) -> None:
        self.script = list(script)
        self.calls = 0

    def receive_events(self) -> list[QueueMessage]:
        outcome = self.script[min(self.calls, len(self.script) - 1)]
        self.calls += 1
        if outcome == "fail":
            raise SQSConnectionError("transient receive failure")
        return []

    def delete_event(self, receipt_handle: str, *, queue_name: str | None = None) -> None:
        raise AssertionError("delete_event no debería ejecutarse en estos escenarios")


def _backoff_dispatcher(
    sqs: ScriptedReceiveSQS, sleeps: list[float], **kwargs: object
) -> Dispatcher:
    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        await asyncio.sleep(0)

    defaults: dict[str, object] = {
        "sqs": sqs,
        "destination_url": "https://collector.example/webhook",
        "secret": TEST_SECRET,
        "http_post": FakeHTTPClient().post,
        "sleep": fake_sleep,
    }
    defaults.update(kwargs)
    return Dispatcher(**defaults)  # type: ignore[arg-type]


def test_consume_backs_off_and_survives_transient_sqs_failures() -> None:
    sqs = ScriptedReceiveSQS(["fail", "fail", "empty"])
    sleeps: list[float] = []
    dispatcher = _backoff_dispatcher(sqs, sleeps)

    async def scenario() -> None:
        task = asyncio.create_task(dispatcher.run_forever(worker_count=1))
        while len(sleeps) < 2 and not task.done():
            await asyncio.sleep(0)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, BaseExceptionGroup):
            await task

    asyncio.run(scenario())

    assert sleeps == [1.0, 2.0]
    assert sqs.calls >= 2


def test_consume_fails_after_max_consecutive_sqs_failures() -> None:
    sqs = ScriptedReceiveSQS(["fail"])
    sleeps: list[float] = []
    dispatcher = _backoff_dispatcher(sqs, sleeps, max_consecutive_sqs_failures=3)

    with pytest.raises(BaseExceptionGroup) as caught:
        asyncio.run(dispatcher.run_forever(worker_count=1))

    assert any(
        isinstance(error, SQSConnectionError) for error in caught.value.exceptions
    )
    assert sleeps == [1.0, 2.0]


def test_successful_receive_resets_the_failure_counter() -> None:
    sqs = ScriptedReceiveSQS(["fail", "fail", "empty", "fail", "fail"])
    sleeps: list[float] = []
    dispatcher = _backoff_dispatcher(sqs, sleeps, max_consecutive_sqs_failures=3)

    async def scenario() -> None:
        task = asyncio.create_task(dispatcher.run_forever(worker_count=1))
        while len(sleeps) < 4 and not task.done():
            await asyncio.sleep(0)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, BaseExceptionGroup):
            await task

    asyncio.run(scenario())

    assert sleeps == [1.0, 2.0, 1.0, 2.0]


def test_backoff_is_capped() -> None:
    sqs = ScriptedReceiveSQS(["fail"])
    sleeps: list[float] = []
    dispatcher = _backoff_dispatcher(
        sqs,
        sleeps,
        max_consecutive_sqs_failures=8,
        retry_backoff_cap_seconds=4.0,
    )

    with pytest.raises(BaseExceptionGroup):
        asyncio.run(dispatcher.run_forever(worker_count=1))

    assert sleeps == [1.0, 2.0, 4.0, 4.0, 4.0, 4.0, 4.0]


def test_backoff_parameters_must_be_positive() -> None:
    sqs = ScriptedReceiveSQS(["empty"])

    with pytest.raises(ValueError):
        _backoff_dispatcher(sqs, [], max_consecutive_sqs_failures=0)
    with pytest.raises(ValueError):
        _backoff_dispatcher(sqs, [], retry_backoff_seconds=0.0)
