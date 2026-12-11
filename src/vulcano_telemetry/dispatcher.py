"""Consumidor asíncrono de SQS con entregas concurrentes acotadas y reentrega gestionada por SQS."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

import requests

from .core_sqs import CoreSQS, QueueMessage
from .event_schema import Event, parse_event
from .exceptions import (
    CorruptedMessageError,
    SQSConnectionError,
    WebhookDeliveryError,
    WebhookSignatureError,
    WebhookTimestampError,
)
from .sanitizer import parse_secret_key, parse_webhook_url
from .webhook_crypto import generate_signature


def dispatch_webhook(
    target_url: str,
    secret: str,
    payload_dict: Mapping[str, Any],
    *,
    trace_id: str | None = None,
    timeout: tuple[float, float] = (3.0, 10.0),
    http_post: Callable[..., Any] | None = None,
) -> Any:
    """Serializa el payload, firma los bytes exactos y los entrega con el contrato principal.

    Usa la misma política que `Dispatcher.process_message`: cabecera
    `X-Webhook-Signature` con `t=<timestamp>,v1=<hex>`, `X-Trace-Id` cuando se
    aporta, timeouts explícitos y sin seguir redirecciones.
    """
    url = parse_webhook_url(target_url)
    post = requests.post if http_post is None else http_post
    payload_bytes = json.dumps(payload_dict, separators=(",", ":")).encode("utf-8")
    signature = generate_signature(secret, int(time.time()), payload_bytes)
    headers = {
        "Content-Type": "application/json",
        "X-Webhook-Signature": signature,
    }
    if trace_id is not None:
        headers["X-Trace-Id"] = trace_id
    return post(
        url,
        data=payload_bytes,
        headers=headers,
        timeout=timeout,
        allow_redirects=False,
    )


class Dispatcher:
    """Entrega cada recibo de SQS una vez y elimina solo las entregas exitosas."""

    def __init__(
        self,
        *,
        sqs: CoreSQS,
        destination_url: str,
        secret: str,
        request_timeout: tuple[float, float] = (3.0, 10.0),
        http_post: Callable[..., Any] | None = None,
        logger: logging.Logger | None = None,
        max_consecutive_sqs_failures: int = 5,
        retry_backoff_seconds: float = 1.0,
        retry_backoff_cap_seconds: float = 30.0,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        if (
            isinstance(max_consecutive_sqs_failures, bool)
            or not isinstance(max_consecutive_sqs_failures, int)
            or max_consecutive_sqs_failures < 1
        ):
            raise ValueError("max_consecutive_sqs_failures debe ser un entero positivo")
        if retry_backoff_seconds <= 0 or retry_backoff_cap_seconds <= 0:
            raise ValueError("los backoffs deben ser positivos")
        self._sqs = sqs
        self._http_post = requests.post if http_post is None else http_post
        self._destination_url = parse_webhook_url(destination_url)
        self._secret = parse_secret_key(secret)
        self._request_timeout = request_timeout
        self._logger = logging.getLogger(__name__) if logger is None else logger
        self._max_consecutive_sqs_failures = max_consecutive_sqs_failures
        self._retry_backoff_seconds = retry_backoff_seconds
        self._retry_backoff_cap_seconds = retry_backoff_cap_seconds
        self._sleep = asyncio.sleep if sleep is None else sleep

    async def process_message(self, message: QueueMessage) -> Event:
        """Valida y reenvía los bytes sin cambios antes de confirmar el recibo."""
        event = parse_event(message.body)
        body_bytes = message.body.encode("utf-8")
        signature = generate_signature(self._secret, int(time.time()), body_bytes)
        try:
            response = await asyncio.to_thread(
                self._http_post,
                self._destination_url,
                data=body_bytes,
                headers={
                    "Content-Type": "application/json",
                    "X-Webhook-Signature": signature,
                    "X-Trace-Id": event.trace_id,
                },
                timeout=self._request_timeout,
                allow_redirects=False,
            )
            if not 200 <= response.status_code < 300:
                raise requests.HTTPError(
                    "El destino no devolvió un estado 2xx",
                    response=response,
                )
            response.raise_for_status()
        except requests.RequestException as err:
            error = WebhookDeliveryError("El destino configurado no aceptó el evento")
            error.add_note(
                f"MessageId: {message.message_id}; WebhookId: {event.event_id}; "
                f"TraceId: {event.trace_id}"
            )
            raise error from err

        self._logger.info(
            "destination_delivery_succeeded",
            extra={
                "event": "destination_delivery_succeeded",
                "TraceId": event.trace_id,
                "MessageId": message.message_id,
                "WebhookId": event.event_id,
                "destination_status": response.status_code,
            },
        )
        try:
            await asyncio.to_thread(
                self._sqs.delete_event,
                message.receipt_handle,
                queue_name=message.queue_name,
            )
        except SQSConnectionError as err:
            self._logger.error(
                "sqs_delete_failed",
                extra={
                    "event": "sqs_delete_failed",
                    "TraceId": event.trace_id,
                    "MessageId": message.message_id,
                    "WebhookId": event.event_id,
                    "error": err,
                },
            )
        return event

    async def process_batch(self, messages: Sequence[QueueMessage]) -> None:
        """Procesa un lote de SQS en paralelo y clasifica los fallos de dominio agrupados."""
        if not messages:
            return
        try:
            async with asyncio.TaskGroup() as task_group:
                for message in messages:
                    task_group.create_task(self._process_message_group(message))
        except* SQSConnectionError:
            raise

    async def _process_message_group(self, message: QueueMessage) -> None:
        try:
            async with asyncio.TaskGroup() as task_group:
                task_group.create_task(self.process_message(message))
        except* WebhookSignatureError as errors:
            self._log_group("queued_signature_rejected", errors, message)
        except* WebhookTimestampError as errors:
            self._log_group("queued_timestamp_rejected", errors, message)
        except* CorruptedMessageError as errors:
            self._log_group("queued_message_rejected", errors, message)
        except* WebhookDeliveryError as errors:
            self._log_group("destination_delivery_failed", errors, message)
        except* SQSConnectionError:
            raise

    def _log_group(
        self,
        event_name: str,
        errors: BaseExceptionGroup,
        message: QueueMessage | None = None,
    ) -> None:
        context: dict[str, object] = {"event": event_name, "error": errors}
        if message is not None:
            context["MessageId"] = message.message_id
        self._logger.error(
            event_name,
            extra=context,
        )

    async def _consume(self) -> None:
        consecutive_failures = 0
        while True:
            try:
                await self.process_next()
            except SQSConnectionError as err:
                consecutive_failures += 1
                if consecutive_failures >= self._max_consecutive_sqs_failures:
                    self._logger.error(
                        "sqs_receive_exhausted",
                        extra={
                            "event": "sqs_receive_exhausted",
                            "consecutive_failures": consecutive_failures,
                            "error": err,
                        },
                    )
                    raise
                delay = min(
                    self._retry_backoff_seconds * 2 ** (consecutive_failures - 1),
                    self._retry_backoff_cap_seconds,
                )
                self._logger.warning(
                    "sqs_receive_backoff",
                    extra={
                        "event": "sqs_receive_backoff",
                        "consecutive_failures": consecutive_failures,
                        "retry_in_seconds": delay,
                        "error": err,
                    },
                )
                await self._sleep(delay)
            else:
                consecutive_failures = 0

    async def process_next(self) -> bool:
        """Recibe y despacha un lote de SQS sin bloquear el bucle de eventos."""
        messages = await asyncio.to_thread(self._sqs.receive_events)
        if not messages:
            return False
        await self.process_batch(messages)
        return True

    async def run_forever(self, *, worker_count: int = 2) -> None:
        """Supervisa la cantidad configurada de consumidores independientes de SQS."""
        if isinstance(worker_count, bool) or not isinstance(worker_count, int) or worker_count < 1:
            raise ValueError("worker_count debe ser un entero positivo")
        async with asyncio.TaskGroup() as task_group:
            for _ in range(worker_count):
                task_group.create_task(self._consume())


__all__ = ["Dispatcher", "dispatch_webhook"]
