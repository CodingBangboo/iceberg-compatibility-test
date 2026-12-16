"""Credential redaction for captured evidence.

handover section 4D requires redacting credentials, tokens, secrets and signed URLs
from everything we capture, and gate 10 requires "No credentials in logs". The
catalog server logs its full property map at startup -- including
``jdbc.password=...`` -- so anything that captures server logs must pass through
here first.

Redaction is applied at capture time, not at render time: evidence files are the
artefact people share, so a secret must never reach disk.
"""

from __future__ import annotations

import re

MASK = "***REDACTED***"

#: Each pattern keeps the identifying key and replaces only the value, so evidence
#: still shows that a credential was present without disclosing it.
#:
#: ORDER MATTERS, and it is load-bearing. Specific patterns must run before the
#: generic key=value one. A test caught the alternative: with the generic pattern
#: first, "Authorization: Bearer <token>" had only the word "Bearer" masked, leaving
#: the token in plain text. Anything added here goes above the generic pattern unless
#: it is genuinely more general.
_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Whole auth header value, scheme and all.
    (
        re.compile(r"(?i)\b(authorization\s*[=:]\s*)\S+(\s+\S+)?"),
        r"\1" + MASK,
    ),
    # Bearer / Basic tokens appearing without an Authorization prefix.
    (re.compile(r"(?i)\b((?:Bearer|Basic)\s+)[A-Za-z0-9._\-=+/]+"), r"\1" + MASK),
    # Basic-auth style credentials inside a URL, e.g. http://user:pass@host
    (re.compile(r"(?i)\b(https?://)([^:/@\s]+):([^@/\s]+)@"), r"\1\2:" + MASK + "@"),
    # Presigned URL signature parameters.
    (
        re.compile(r"(?i)([?&](?:X-Amz-Signature|X-Amz-Security-Token|Signature)=)[^&\s]+"),
        r"\1" + MASK,
    ),
    # JSON string values: "password": "value"
    (
        re.compile(
            r"(?i)(\"[\w.\-]*(?:password|secret|token|credential|access[_-]?key)[\w.\-]*\"\s*:\s*)"
            r"\"[^\"]*\"",
        ),
        r"\1\"" + MASK + "\"",
    ),
    # Generic key=value and key: value, e.g. jdbc.password=iceberg, MINIO_SECRET_KEY: x
    (
        re.compile(
            r"(?i)\b((?:[\w.\-]*)(?:password|passwd|secret|secret[_-]?key|access[_-]?key"
            r"|secret[_-]?access[_-]?key|token|credential|auth)[\w.\-]*)"
            r"(\s*[=:]\s*)(\"?)([^\s,;\"'}\)]+)",
            re.MULTILINE,
        ),
        r"\1\2\3" + MASK,
    ),
)


def redact_text(text: str) -> str:
    """Mask credential-shaped values in a block of text."""
    if not text:
        return text
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def redact_lines(lines: list[str]) -> list[str]:
    return [redact_text(line) for line in lines]


def redact_value(value: object) -> object:
    """Recursively redact strings inside nested structures.

    Dict keys that themselves name a credential have their whole value masked, even
    when the value is not string-shaped.
    """
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        redacted: dict[object, object] = {}
        for key, inner in value.items():
            if isinstance(key, str) and re.search(
                r"(?i)password|secret|token|credential|access[_-]?key|authorization", key
            ):
                redacted[key] = MASK
            else:
                redacted[key] = redact_value(inner)
        return redacted
    if isinstance(value, list):
        return [redact_value(v) for v in value]
    if isinstance(value, tuple):
        return tuple(redact_value(v) for v in value)
    return value
