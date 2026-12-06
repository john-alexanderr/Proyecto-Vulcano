"""Punto de entrada de la línea de comandos; importarlo no inicia recursos ni accede a la red."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from collections.abc import Sequence
from typing import NoReturn

from .config import Settings
from .core_sqs import CoreSQS
from .dispatcher import Dispatcher
from .event_schema import parse_event
from .exceptions import (
    SQSConnectionError,
    VulcanoError,
    WebhookDeliveryError,
    WebhookSignatureError,
    WebhookTimestampError,
)
from .logging_engine import LoggingRuntime, configure_logging
from .sanitizer import (
    parse_dlq_name,
    parse_queue_name,
    parse_secret_key,
    parse_wait_time,
    parse_webhook_url,
)
from .webhook_receiver import create_app


class _SpanishHelpFormatter(argparse.HelpFormatter):
    """Muestra las etiquetas estándar de argparse en español."""

    def _format_usage(self, usage, actions, groups, prefix) -> str:  # type: ignore[override]
        if prefix is None:
            prefix = "uso: "
        return super()._format_usage(usage, actions, groups, prefix)


class _SpanishArgumentParser(argparse.ArgumentParser):
    """ArgumentParser con ayuda y errores base en español."""

    def __init__(self, *args, **kwargs) -> None:
        kwargs.setdefault("add_help", False)
        kwargs.setdefault("formatter_class", _SpanishHelpFormatter)
        super().__init__(*args, **kwargs)
        self._positionals.title = "argumentos posicionales"
        self._optionals.title = "opciones"
        self.add_argument(
            "-h",
            "--help",
            action="help",
            default=argparse.SUPPRESS,
            help="mostrar esta ayuda y salir",
        )

    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(2, f"{self.prog}: error: {message}\n")

    def _check_value(self, action, value) -> None:  # type: ignore[override]
        if isinstance(action, argparse._SubParsersAction):
            if value not in action.choices:
                choices = ", ".join(action.choices)
                self.error(f"subcomando inválido: {value!r} (opciones: {choices})")
            return
        super()._check_value(action, value)


def _port_number(value: str) -> int:
    try:
        port = int(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError("el puerto debe ser un entero entre 1 y 65535") from err
    if not 1 <= port <= 65_535:
        raise argparse.ArgumentTypeError("el puerto debe ser un entero entre 1 y 65535")
    return port


def _queue_name(value: str) -> str:
    try:
        return parse_queue_name(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def _dlq_name(value: str) -> str:
    try:
        return parse_dlq_name(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def _wait_time(value: str) -> int:
    try:
        return parse_wait_time(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def _webhook_url(value: str) -> str:
    try:
        return parse_webhook_url(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def _secret_key(value: str) -> str:
    try:
        return parse_secret_key(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def _add_queue_options(parser: argparse.ArgumentParser) -> None:
    """Incorpora los sanitizadores de colas y endpoint al parser."""
    parser.add_argument(
        "--queue",
        type=_queue_name,
        default=None,
        help="nombre de la cola SQS (por defecto: VULCANO_QUEUE_NAME)",
    )
    parser.add_argument(
        "--dlq",
        type=_dlq_name,
        default=None,
        help="nombre de la cola de mensajes fallidos (por defecto: VULCANO_DLQ_NAME)",
    )
    parser.add_argument(
        "--sqs-endpoint",
        type=_webhook_url,
        default=None,
        help="endpoint HTTP(S) de SQS/LocalStack (por defecto: VULCANO_SQS_ENDPOINT_URL)",
    )


def build_parser() -> argparse.ArgumentParser:
    """Crea el analizador sin leer la configuración ni iniciar recursos."""
    parser = _SpanishArgumentParser(
        prog="vulcano-telemetry",
        description="Ejecuta el pipeline de eventos firmados desde webhook hasta SQS.",
    )
    commands = parser.add_subparsers(
        dest="command",
        required=False,
        parser_class=_SpanishArgumentParser,
    )

    producer = commands.add_parser(
        "produce-sqs",
        help="publica un evento validado desde --event-json o la entrada estándar",
    )
    producer.add_argument(
        "--event-json",
        help="texto JSON del evento (lee la entrada estándar si se omite)",
    )
    _add_queue_options(producer)

    receiver = commands.add_parser(
        "start-receiver",
        help="ejecuta el receptor firmado de POST /webhook",
    )
    receiver.add_argument(
        "--host",
        default="0.0.0.0",
        help="host de escucha HTTP (predeterminado: 0.0.0.0)",
    )
    receiver.add_argument("--port", type=_port_number, default=8000, help="puerto HTTP")
    receiver.add_argument(
        "--secret",
        type=_secret_key,
        default=None,
        help="secreto HMAC de al menos 16 caracteres (por defecto: VULCANO_WEBHOOK_SECRET)",
    )
    _add_queue_options(receiver)

    dispatcher = commands.add_parser(
        "start-dispatcher",
        help="entrega los eventos encolados al destino configurado",
    )
    dispatcher.add_argument(
        "--url",
        type=_webhook_url,
        default=None,
        help="URL HTTP(S) de destino (por defecto: VULCANO_DESTINATION_URL)",
    )
    dispatcher.add_argument(
        "--wait-time",
        type=_wait_time,
        default=None,
        help=(
            "segundos de long polling entre 1 y 20 "
            "(por defecto: VULCANO_RECEIVER_WAIT_TIME_SECONDS)"
        ),
    )
    dispatcher.add_argument(
        "--secret",
        type=_secret_key,
        default=None,
        help="secreto HMAC de al menos 16 caracteres (por defecto: VULCANO_WEBHOOK_SECRET)",
    )
    _add_queue_options(dispatcher)
    return parser


def _read_producer_body(event_json: str | None) -> bytes:
    if event_json is not None:
        return event_json.encode("utf-8")
    return sys.stdin.buffer.read()


async def _supervise_dispatcher(dispatcher: Dispatcher) -> None:
    async with asyncio.TaskGroup() as task_group:
        task_group.create_task(dispatcher.run_forever())


def _run_dispatcher(dispatcher: Dispatcher, logger: logging.Logger) -> int:
    failed = False
    try:
        asyncio.run(_supervise_dispatcher(dispatcher))
    except* WebhookSignatureError as errors:
        logger.error(
            "dispatcher_signature_error_group",
            extra={"event": "dispatcher_signature_error_group", "error": errors},
        )
        failed = True
    except* WebhookTimestampError as errors:
        logger.error(
            "dispatcher_timestamp_error_group",
            extra={"event": "dispatcher_timestamp_error_group", "error": errors},
        )
        failed = True
    except* SQSConnectionError as errors:
        logger.error(
            "dispatcher_sqs_error_group",
            extra={"event": "dispatcher_sqs_error_group", "error": errors},
        )
        failed = True
    except* WebhookDeliveryError as errors:
        logger.error(
            "dispatcher_delivery_error_group",
            extra={"event": "dispatcher_delivery_error_group", "error": errors},
        )
        failed = True
    return 1 if failed else 0


def _environment_with_cli_overrides(args: argparse.Namespace) -> dict[str, str]:
    """Combina el entorno con los valores ya validados por argparse."""
    environment = dict(os.environ)
    overrides = {
        "VULCANO_QUEUE_NAME": getattr(args, "queue", None),
        "VULCANO_DLQ_NAME": getattr(args, "dlq", None),
        "VULCANO_SQS_ENDPOINT_URL": getattr(args, "sqs_endpoint", None),
        "VULCANO_WEBHOOK_SECRET": getattr(args, "secret", None),
        "VULCANO_RECEIVER_WAIT_TIME_SECONDS": getattr(args, "wait_time", None),
        "VULCANO_DESTINATION_URL": getattr(args, "url", None),
    }
    for name, value in overrides.items():
        if value is not None:
            environment[name] = str(value)
    return environment


def _run_command(args: argparse.Namespace) -> int:
    needs_secret = args.command in {"start-receiver", "start-dispatcher"}
    needs_destination = args.command == "start-dispatcher"
    settings = Settings.from_env(
        _environment_with_cli_overrides(args),
        require_secret=needs_secret,
        require_destination=needs_destination,
    )
    logging_runtime: LoggingRuntime | None = None
    sqs: CoreSQS | None = None
    logger = logging.getLogger("vulcano_telemetry")
    try:
        logging_runtime = configure_logging(
            settings.log_path,
            max_bytes=settings.log_rotation_bytes,
            backup_count=settings.log_backup_count,
            logger=logger,
        )
        sqs = CoreSQS(settings)
        sqs.ensure_queues()

        if args.command == "produce-sqs":
            raw_body = _read_producer_body(args.event_json)
            event = parse_event(raw_body)
            body = raw_body.decode("utf-8")
            message_id = sqs.send_event(body, event)
            logger.info(
                "event_published",
                extra={
                    "event": "event_published",
                    "TraceId": event.trace_id,
                    "MessageId": message_id,
                    "WebhookId": event.event_id,
                },
            )
            print(f"Mensaje SQS publicado: {message_id}")
            return 0

        if args.command == "start-receiver":
            app = create_app(settings=settings, sqs=sqs, logger=logger)
            import uvicorn

            uvicorn.run(app, host=args.host, port=args.port, log_config=None)
            return 0

        dispatcher = Dispatcher(
            sqs=sqs,
            destination_url=settings.destination_url,
            secret=settings.webhook_secret or "",
            logger=logger,
        )
        return _run_dispatcher(dispatcher, logger)
    finally:
        try:
            if sqs is not None:
                sqs.close()
        finally:
            if logging_runtime is not None:
                logging_runtime.close()


def main(argv: Sequence[str] | None = None) -> int:
    """Analiza primero para que la ayuda sea segura e inicia solo el entorno seleccionado."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.error(
            "se requiere un subcomando: produce-sqs, start-receiver o start-dispatcher"
        )
    try:
        return _run_command(args)
    except VulcanoError as err:
        print(f"vulcano-telemetry: {err}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
