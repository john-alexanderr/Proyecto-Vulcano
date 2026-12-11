"""Configuración de entorno validada, cargada solo al ejecutar un comando de la CLI.

Centralizar aquí el análisis del entorno evita duplicar valores predeterminados y permite que
argparse muestre la ayuda sin leer secretos ni inicializar clientes de AWS.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping

from .exceptions import ConfigurationError
from .sanitizer import (
    parse_dlq_name,
    parse_queue_name,
    parse_secret_key,
    parse_wait_time,
    parse_webhook_url,
)

LOG_ROTATION_BYTES = 2 * 1024 * 1024
LOG_BACKUP_COUNT = 3
MAX_BODY_BYTES = 1024 * 1024


def _read_integer(
    environment: Mapping[str, str],
    name: str,
    default: int,
    *,
    minimum: int,
    maximum: int | None = None,
) -> int:
    raw_value = environment.get(name, str(default))
    try:
        value = int(raw_value)
    except (TypeError, ValueError) as err:
        raise ConfigurationError(f"{name} debe ser un entero") from err
    if str(raw_value) != str(value):
        raise ConfigurationError(f"{name} debe ser un entero")
    if value < minimum or (maximum is not None and value > maximum):
        if maximum is not None:
            raise ConfigurationError(f"{name} debe ser un entero entre {minimum} y {maximum}")
        raise ConfigurationError(f"{name} debe ser un entero mayor o igual a {minimum}")
    return value


@dataclass(frozen=True)
class Settings:
    """Configuración de un proceso; todos los valores predeterminados
    coinciden con la documentación.
    """

    webhook_secret: str | None = None
    sqs_endpoint_url: str | None = "http://localhost:4566"
    aws_region: str = "us-east-1"
    queue_name: str = "vulcano-events-queue"
    dlq_name: str = "vulcano-events-dlq"
    visibility_timeout_seconds: int = 30
    max_receive_count: int = 5
    receiver_wait_time_seconds: int = 10
    destination_url: str = "http://localhost:8080/webhook"
    tolerance_seconds: int = 300
    log_path: str = "logs/vulcano-telemetry.jsonl"
    log_rotation_bytes: int = LOG_ROTATION_BYTES
    log_backup_count: int = LOG_BACKUP_COUNT
    max_body_bytes: int = MAX_BODY_BYTES

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        require_secret: bool = False,
        require_destination: bool = False,
    ) -> Settings:
        """Carga y valida la configuración sin crear clientes ni manejadores."""
        environment = os.environ if environ is None else environ
        secret = environment.get("VULCANO_WEBHOOK_SECRET")
        if require_secret:
            try:
                secret = parse_secret_key(secret) if secret is not None else None
            except ValueError as err:
                raise ConfigurationError(str(err)) from err
            if secret is None:
                raise ConfigurationError("VULCANO_WEBHOOK_SECRET debe estar configurado")
        elif secret is not None and (not secret or secret.isspace()):
            raise ConfigurationError(
                "VULCANO_WEBHOOK_SECRET no puede estar vacío cuando se proporciona"
            )

        endpoint = environment.get("VULCANO_SQS_ENDPOINT_URL", "http://localhost:4566")
        if endpoint:
            try:
                endpoint = parse_webhook_url(endpoint)
            except ValueError as err:
                raise ConfigurationError(f"VULCANO_SQS_ENDPOINT_URL inválido: {err}") from err
        else:
            endpoint = None

        region = environment.get("AWS_DEFAULT_REGION", "us-east-1")
        if not region or region != region.strip():
            raise ConfigurationError("AWS_DEFAULT_REGION no puede estar vacío")

        try:
            queue_name = parse_queue_name(
                environment.get("VULCANO_QUEUE_NAME", "vulcano-events-queue")
            )
            dlq_name = parse_dlq_name(
                environment.get("VULCANO_DLQ_NAME", "vulcano-events-dlq")
            )
        except ValueError as err:
            raise ConfigurationError(f"Configuración de colas SQS inválida: {err}") from err
        if queue_name == dlq_name:
            raise ConfigurationError("VULCANO_QUEUE_NAME y VULCANO_DLQ_NAME deben ser distintos")

        destination = environment.get(
            "VULCANO_DESTINATION_URL", "http://localhost:8080/webhook"
        )
        if require_destination:
            try:
                destination = parse_webhook_url(destination)
            except ValueError as err:
                raise ConfigurationError(f"VULCANO_DESTINATION_URL inválido: {err}") from err

        try:
            wait_time = parse_wait_time(
                environment.get("VULCANO_RECEIVER_WAIT_TIME_SECONDS", "10")
            )
        except ValueError as err:
            raise ConfigurationError(
                f"VULCANO_RECEIVER_WAIT_TIME_SECONDS inválido: {err}"
            ) from err

        return cls(
            webhook_secret=secret,
            sqs_endpoint_url=endpoint,
            aws_region=region,
            queue_name=queue_name,
            dlq_name=dlq_name,
            visibility_timeout_seconds=_read_integer(
                environment,
                "VULCANO_SQS_VISIBILITY_TIMEOUT_SECONDS",
                30,
                minimum=0,
                maximum=43_200,
            ),
            max_receive_count=_read_integer(
                environment,
                "VULCANO_SQS_MAX_RECEIVE_COUNT",
                5,
                minimum=1,
                maximum=1_000,
            ),
            receiver_wait_time_seconds=wait_time,
            destination_url=destination,
            tolerance_seconds=_read_integer(
                environment,
                "VULCANO_TOLERANCE_SEC",
                300,
                minimum=0,
            ),
            log_path=environment.get("VULCANO_LOG_PATH", "logs/vulcano-telemetry.jsonl"),
            log_rotation_bytes=LOG_ROTATION_BYTES,
            log_backup_count=LOG_BACKUP_COUNT,
            max_body_bytes=_read_integer(
                environment,
                "VULCANO_MAX_BODY_BYTES",
                MAX_BODY_BYTES,
                minimum=1,
            ),
        )
