"""Standardized logging setup for Big Data pipelines and ML processes."""

import logging
import sys
from src.config.config import LOGS_DIR

def get_logger(name: str) -> logging.Logger:
    """Returns a configured logger with console and file handlers."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        formatter = logging.Formatter(
            "[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        
        # Console Handler
        c_handler = logging.StreamHandler(sys.stdout)
        c_handler.setFormatter(formatter)
        logger.addHandler(c_handler)
        
        # File Handler
        f_handler = logging.FileHandler(LOGS_DIR / "pipeline.log", encoding="utf-8")
        f_handler.setFormatter(formatter)
        logger.addHandler(f_handler)
        
    return logger
