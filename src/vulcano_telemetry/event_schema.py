"""Validación del sobre JSON del evento sin reescribir el cuerpo original."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .exceptions import CorruptedMessageError

_SAFE_TRACE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


@dataclass(frozen=True)
class Event:
    """Metadatos validados para los atributos de SQS y la correlación."""

    event_id: str
    event_type: str
    occurred_at: str
    trace_id: str
    payload: Any


def _reject_nonfinite(value: str) -> None:
    raise ValueError(f"No se permite un número JSON no finito: {value}")


def _validate_text_field(envelope: dict[str, Any], name: str, max_length: int) -> str:
    value = envelope.get(name)
    if not isinstance(value, str) or not value.strip() or len(value) > max_length:
        raise CorruptedMessageError(
            f"El campo {name!r} del evento debe ser una cadena no vacía"
        )
    if any(ord(character) < 32 or ord(character) == 127 for character in value):
        raise CorruptedMessageError(
            f"El campo {name!r} del evento contiene un carácter de control"
        )
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as err:
        raise CorruptedMessageError(
            f"El campo {name!r} del evento no es texto Unicode válido"
        ) from err
    return value


def parse_event(raw_body: bytes | str) -> Event:
    """Valida JSON UTF-8 y los campos requeridos sin modificar `raw_body`."""
    try:
        text = raw_body.decode("utf-8") if isinstance(raw_body, bytes) else raw_body
        if not isinstance(text, str):
            raise TypeError("El cuerpo del evento debe ser bytes o texto")
        envelope = json.loads(text, parse_constant=_reject_nonfinite)
    except (TypeError, ValueError, RecursionError) as err:
        raise CorruptedMessageError(
            "El cuerpo de la solicitud debe ser JSON UTF-8 válido"
        ) from err

    if not isinstance(envelope, dict):
        raise CorruptedMessageError("El cuerpo del evento debe ser un objeto JSON")
    missing = {"event_id", "event_type", "occurred_at", "trace_id", "payload"} - envelope.keys()
    if missing:
        missing_fields = ", ".join(sorted(missing))
        raise CorruptedMessageError(
            f"Al sobre del evento le faltan campos requeridos: {missing_fields}"
        )

    event_id = _validate_text_field(envelope, "event_id", 256)
    event_type = _validate_text_field(envelope, "event_type", 256)
    occurred_at = _validate_text_field(envelope, "occurred_at", 128)
    try:
        parsed_occurred_at = datetime.fromisoformat(occurred_at)
    except ValueError as err:
        raise CorruptedMessageError(
            "El campo 'occurred_at' del evento debe ser una fecha ISO-8601 "
            "con zona horaria"
        ) from err
    if parsed_occurred_at.tzinfo is None:
        raise CorruptedMessageError(
            "El campo 'occurred_at' del evento debe ser una fecha ISO-8601 "
            "con zona horaria"
        )

    trace_id = _validate_text_field(envelope, "trace_id", 128)
    if _SAFE_TRACE_ID.fullmatch(trace_id) is None:
        raise CorruptedMessageError(
            "El campo 'trace_id' del evento debe usar caracteres ASCII seguros"
        )

    return Event(
        event_id=event_id,
        event_type=event_type,
        occurred_at=occurred_at,
        trace_id=trace_id,
        payload=envelope["payload"],
    )
