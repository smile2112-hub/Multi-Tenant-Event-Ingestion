import json
import logging
import sys

from app.logging_config import JsonFormatter


def test_json_formatter_does_not_include_exception_message():
    try:
        raise RuntimeError("credential-value must not appear in logs")
    except RuntimeError:
        record = logging.LogRecord(
            name="api",
            level=logging.ERROR,
            pathname=__file__,
            lineno=1,
            msg="dependency check failed",
            args=(),
            exc_info=sys.exc_info(),
        )

    formatted = JsonFormatter().format(record)
    log_entry = json.loads(formatted)

    assert log_entry["error_type"] == "RuntimeError"
    assert "credential-value" not in formatted
