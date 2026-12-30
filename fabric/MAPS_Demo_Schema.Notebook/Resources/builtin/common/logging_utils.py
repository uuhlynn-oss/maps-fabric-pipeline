"""Small consistent logger used by MAPS Fabric notebooks."""

from datetime import datetime, timezone


def _log(level: str, message: str) -> None:
    timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    print(f"[{timestamp}] [{level}] {message}")


def log_info(message: str) -> None:
    _log("INFO", message)


def log_warning(message: str) -> None:
    _log("WARN", message)


def log_error(message: str) -> None:
    _log("ERROR", message)


def log_step(step_name: str) -> None:
    _log("STEP", f"===== {step_name} =====")
