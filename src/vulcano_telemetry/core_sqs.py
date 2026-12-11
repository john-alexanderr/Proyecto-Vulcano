"""Cliente síncrono de Boto3 para SQS, funciones de productor/consumidor y configuración de DLQ."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import boto3
from botocore.exceptions import BotoCoreError, ClientError, ConnectTimeoutError, ReadTimeoutError

from .config import Settings
from .event_schema import Event
from .exceptions import (
    CorruptedMessageError,
    QueueTimeoutError,
    SQSConnectionError,
)
from .sanitizer import (
    parse_dlq_name,
    parse_queue_identifier,
    parse_queue_name,
    parse_wait_time,
)

DEFAULT_LOCALSTACK_ENDPOINT = "http://localhost:4566"
_LOCALSTACK_HOSTS = {"localhost", "localstack", "127.0.0.1", "::1"}


@dataclass(frozen=True)
class QueueMessage:
    """Campos de SQS necesarios para validar, entregar y confirmar un mensaje."""

    message_id: str
    receipt_handle: str
    body: str
    queue_name: str


def get_sqs_client(
    endpoint_url: str | None = DEFAULT_LOCALSTACK_ENDPOINT,
    *,
    region_name: str | None = None,
) -> Any:
    """Crea un cliente síncrono de SQS y usa credenciales ficticias solo con LocalStack."""
    if region_name is None:
        region_name = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    parameters: dict[str, object] = {
        "region_name": region_name,
    }
    if endpoint_url is not None:
        parameters["endpoint_url"] = endpoint_url
        try:
            endpoint_host = urlsplit(endpoint_url).hostname
        except ValueError as err:
            raise ValueError("la URL del endpoint de SQS es inválida") from err
        if endpoint_host in _LOCALSTACK_HOSTS:
            parameters["aws_access_key_id"] = os.environ.get("AWS_ACCESS_KEY_ID") or "test"
            parameters["aws_secret_access_key"] = os.environ.get("AWS_SECRET_ACCESS_KEY") or "test"
    try:
        return boto3.client("sqs", **parameters)
    except (ClientError, BotoCoreError) as err:
        error = SQSConnectionError("No se pudo inicializar el cliente de SQS")
        error.add_note("Operación SQS: crear cliente")
        raise error from err


def _raise_sqs_error(operation: str, queue_name: str, err: Exception) -> None:
    if isinstance(err, (ReadTimeoutError, ConnectTimeoutError)):
        error: SQSConnectionError = QueueTimeoutError(
            f"La operación SQS {operation} agotó el tiempo de espera"
        )
    else:
        error = SQSConnectionError(f"La operación SQS {operation} falló")
    error.add_note(f"Operación SQS: {operation}; cola: {queue_name}")
    if isinstance(err, ClientError):
        response_error = err.response.get("Error", {})
        code = response_error.get("Code")
        if code:
            error.add_note(f"Código de error de AWS: {code}")
    raise error from err


def send_event(
    client: Any,
    queue_url: str,
    body: str,
    event: Event,
    *,
    queue_name: str = "configured-queue",
) -> str:
    """Envía la cadena del evento sin cambios y los atributos de mensaje requeridos."""
    try:
        response = client.send_message(
            QueueUrl=queue_url,
            MessageBody=body,
            MessageAttributes={
                "TraceId": {"DataType": "String", "StringValue": event.trace_id},
                "EventTopic": {"DataType": "String", "StringValue": event.event_type},
                "Timestamp": {"DataType": "String", "StringValue": event.occurred_at},
            },
        )
        return str(response["MessageId"])
    except (ClientError, BotoCoreError) as err:
        _raise_sqs_error("SendMessage", queue_name, err)
    except (KeyError, TypeError) as err:
        _raise_sqs_error("validación de la respuesta de SendMessage", queue_name, err)


def receive_events(
    client: Any,
    queue_url: str,
    *,
    wait_time_seconds: int = 10,
    max_messages: int = 1,
    queue_name: str = "configured-queue",
) -> list[QueueMessage]:
    """Recibe un mensaje de SQS por defecto; las consultas vacías
    devuelven una lista vacía.
    """
    wait_time = parse_wait_time(wait_time_seconds)
    if (
        isinstance(max_messages, bool)
        or not isinstance(max_messages, int)
        or not 1 <= max_messages <= 10
    ):
        raise ValueError("max_messages debe ser un entero entre 1 y 10")
    try:
        response = client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=max_messages,
            WaitTimeSeconds=wait_time,
            MessageAttributeNames=["All"],
        )
    except (ClientError, BotoCoreError) as err:
        _raise_sqs_error("ReceiveMessage", queue_name, err)

    if not isinstance(response, dict):
        error = SQSConnectionError("SQS ReceiveMessage devolvió una respuesta inválida")
        error.add_note(f"Operación SQS: ReceiveMessage; cola: {queue_name}")
        raise error
    raw_messages = response.get("Messages", [])
    if not isinstance(raw_messages, list):
        raise CorruptedMessageError(
            "SQS ReceiveMessage devolvió una lista de mensajes inválida"
        )
    messages: list[QueueMessage] = []
    for raw_message in raw_messages:
        try:
            messages.append(
                QueueMessage(
                    message_id=str(raw_message["MessageId"]),
                    receipt_handle=str(raw_message["ReceiptHandle"]),
                    body=str(raw_message["Body"]),
                    queue_name=queue_name,
                )
            )
        except (KeyError, TypeError) as err:
            error = CorruptedMessageError("SQS devolvió un mensaje sin los campos requeridos")
            error.add_note(f"Cola SQS: {queue_name}")
            raise error from err
    return messages


def delete_event(
    client: Any,
    queue_url: str,
    receipt_handle: str,
    *,
    queue_name: str = "configured-queue",
) -> None:
    """Elimina un recibo tras una entrega exitosa; los fallos quedan sujetos al reenvío de SQS."""
    try:
        client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)
    except (ClientError, BotoCoreError) as err:
        _raise_sqs_error("DeleteMessage", queue_name, err)


class CoreSQS:
    """Adaptador de colas; los roles asíncronos delegan las llamadas
    síncronas de Boto3.
    """

    def __init__(self, settings: Settings, *, client: Any | None = None) -> None:
        self.settings = settings
        parse_queue_name(settings.queue_name)
        parse_dlq_name(settings.dlq_name)
        parse_wait_time(settings.receiver_wait_time_seconds)
        self._client = (
            get_sqs_client(settings.sqs_endpoint_url, region_name=settings.aws_region)
            if client is None
            else client
        )
        self._queue_urls: dict[str, str] = {}

    def ensure_queues(self) -> None:
        """Crea colas estándar y configura el reenvío a la DLQ."""
        try:
            dead_letter_url = self._client.create_queue(
                QueueName=self.settings.dlq_name
            )["QueueUrl"]
            main_url = self._client.create_queue(
                QueueName=self.settings.queue_name
            )["QueueUrl"]
            dead_letter_arn = self._client.get_queue_attributes(
                QueueUrl=dead_letter_url,
                AttributeNames=["QueueArn"],
            )["Attributes"]["QueueArn"]
            redrive_policy = json.dumps(
                {
                    "deadLetterTargetArn": dead_letter_arn,
                    "maxReceiveCount": str(self.settings.max_receive_count),
                },
                separators=(",", ":"),
            )
            self._client.set_queue_attributes(
                QueueUrl=main_url,
                Attributes={
                    "VisibilityTimeout": str(self.settings.visibility_timeout_seconds),
                    "RedrivePolicy": redrive_policy,
                },
            )
        except (ClientError, BotoCoreError) as err:
            _raise_sqs_error("CreateQueue/SetQueueAttributes", self.settings.queue_name, err)
        except (KeyError, TypeError) as err:
            _raise_sqs_error(
                "validación de la respuesta de configuración de colas",
                self.settings.queue_name,
                err,
            )
        self._queue_urls[self.settings.queue_name] = main_url
        self._queue_urls[self.settings.dlq_name] = dead_letter_url

    def get_queue_url(self, queue_name: str) -> str:
        """Resuelve la URL configurada de la cola principal o de la DLQ de Vulcano."""
        name = parse_queue_identifier(queue_name)
        if name not in self._queue_urls:
            try:
                response = self._client.get_queue_url(QueueName=name)
                self._queue_urls[name] = response["QueueUrl"]
            except (ClientError, BotoCoreError) as err:
                _raise_sqs_error("GetQueueUrl", name, err)
            except (KeyError, TypeError) as err:
                _raise_sqs_error("validación de la respuesta de GetQueueUrl", name, err)
        return self._queue_urls[name]

    def send_event(self, body: str, event: Event) -> str:
        return send_event(
            self._client,
            self.get_queue_url(self.settings.queue_name),
            body,
            event,
            queue_name=self.settings.queue_name,
        )

    def receive_events(
        self,
        *,
        queue_name: str | None = None,
        wait_time_seconds: int | None = None,
        max_messages: int = 1,
    ) -> list[QueueMessage]:
        name = (
            self.settings.queue_name
            if queue_name is None
            else parse_queue_identifier(queue_name)
        )
        wait_time = (
            self.settings.receiver_wait_time_seconds
            if wait_time_seconds is None
            else parse_wait_time(wait_time_seconds)
        )
        return receive_events(
            self._client,
            self.get_queue_url(name),
            wait_time_seconds=wait_time,
            max_messages=max_messages,
            queue_name=name,
        )

    def receive_message(
        self,
        *,
        queue_name: str | None = None,
        wait_time_seconds: int | None = None,
    ) -> QueueMessage | None:
        """Consumidor de un mensaje para mantener la compatibilidad con clientes existentes."""
        messages = self.receive_events(
            queue_name=queue_name,
            wait_time_seconds=wait_time_seconds,
            max_messages=1,
        )
        return messages[0] if messages else None

    def delete_event(self, receipt_handle: str, *, queue_name: str | None = None) -> None:
        name = (
            self.settings.queue_name
            if queue_name is None
            else parse_queue_identifier(queue_name)
        )
        delete_event(
            self._client,
            self.get_queue_url(name),
            receipt_handle,
            queue_name=name,
        )

    def delete_message(self, receipt_handle: str, *, queue_name: str | None = None) -> None:
        """Nombre compatible para la eliminación explícita de recibos."""
        self.delete_event(receipt_handle, queue_name=queue_name)

    def delete_queue(self, queue_name: str) -> None:
        name = parse_queue_identifier(queue_name)
        try:
            self._client.delete_queue(QueueUrl=self.get_queue_url(name))
        except (ClientError, BotoCoreError) as err:
            _raise_sqs_error("DeleteQueue", name, err)

    def close(self) -> None:
        close = getattr(self._client, "close", None)
        if callable(close):
            close()


__all__ = [
    "CoreSQS",
    "QueueMessage",
    "delete_event",
    "get_sqs_client",
    "receive_events",
    "send_event",
]
