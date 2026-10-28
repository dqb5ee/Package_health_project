"""Per-task logging: every message goes to the Prefect logger and to logs/<task>.log."""

import logging
from pathlib import Path

from prefect import get_run_logger

LOG_DIR = Path(__file__).resolve().parent.parent / "logs"
LOG_FORMAT = "%(asctime)s | %(levelname)-7s | %(message)s"


class TeeLogger(logging.LoggerAdapter):
    """Sends each record to the Prefect run logger and to a plain file logger."""

    def __init__(self, run_logger: logging.LoggerAdapter, file_logger: logging.Logger):
        super().__init__(file_logger, {})
        self.run_logger = run_logger

    def log(self, level, msg, *args, **kwargs):
        self.run_logger.log(level, msg, *args, **kwargs)
        self.logger.log(level, msg, *args, **kwargs)


def _file_logger(name: str) -> logging.Logger:
    """Return a logger that appends to logs/<name>.log, adding the handler only once."""
    logger = logging.getLogger(f"pipeline.{name}")
    logger.setLevel(logging.INFO)
    logger.propagate = False  # the Prefect logger already handles console output
    if not logger.handlers:
        LOG_DIR.mkdir(exist_ok=True)
        handler = logging.FileHandler(LOG_DIR / f"{name}.log")
        handler.setFormatter(logging.Formatter(LOG_FORMAT))
        logger.addHandler(handler)
    return logger


def task_logger(name: str) -> TeeLogger:
    """Logger for use inside a Prefect task or flow; `name` sets the log file name."""
    return TeeLogger(get_run_logger(), _file_logger(name))
