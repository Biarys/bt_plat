import logging
import logging.config
import os

logger = logging.getLogger(__name__)


def setup_log(folder="LOGS", level="INFO"):
    """
    Logs to the console and to folder/file.log, which is written again on every call. Call it
    once at the start of a script. Without it Python's default applies: warnings and errors go
    to stderr and nothing is written to a file.
    """
    os.makedirs(folder, exist_ok=True)
    logging.config.dictConfig({
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "default": {"format": "%(levelname)s - %(asctime)s - %(name)s - %(message)s"},
        },
        "handlers": {
            "console": {
                "class": "logging.StreamHandler",
                "formatter": "default",
                "level": level,
                "stream": "ext://sys.stdout",
            },
            "file": {
                "class": "logging.FileHandler",
                "formatter": "default",
                "level": "DEBUG",
                "filename": os.path.join(folder, "file.log"),
                "mode": "w",
            },
        },
        "root": {"level": level, "handlers": ["console", "file"]},
    })
    logger.info("Logging is set up.")
