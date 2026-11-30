# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from collections.abc import Iterable, Mapping
from typing import Any


def logging_config(
    log_file: str,
    debug: bool,
    debug_loggers: Iterable[str] = (),
    separate_files: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Logging of a DBImport server as a logging.config.dictConfig dict.

    Messages go to stdout and to log_file. A logger in separate_files
    writes to stdout and its own file instead. Lines on stdout name their
    logger, as the loggers of all files meet there. The files are reopened
    when logrotate moves them. debug raises debug_loggers and the loggers
    in separate_files to DEBUG; the root logger stays at INFO, as libraries
    such as botocore log request and response bodies at DEBUG.
    """
    if debug:
        log_format = "%(asctime)s %(levelname)s %(name)s %(funcName)s - %(message)s"
        stdout_format = log_format
    else:
        log_format = "%(asctime)s %(levelname)s - %(message)s"
        stdout_format = "%(asctime)s %(levelname)s %(name)s - %(message)s"
    level = "DEBUG" if debug else "INFO"
    separate = dict(separate_files or {})

    handlers: dict[str, dict[str, Any]] = {
        "stdout": {
            "class": "logging.StreamHandler",
            "formatter": "stdout",
            "stream": "ext://sys.stdout",
        },
        "file": {
            "class": "logging.handlers.WatchedFileHandler",
            "formatter": "default",
            "filename": log_file,
        },
    }
    loggers: dict[str, dict[str, Any]] = {
        name: {"level": level} for name in debug_loggers
    }
    # One handler per file, also when several loggers write to it.
    file_handlers = {
        filename: f"file_{number}"
        for number, filename in enumerate(dict.fromkeys(separate.values()))
    }
    for filename, handler in file_handlers.items():
        handlers[handler] = {
            "class": "logging.handlers.WatchedFileHandler",
            "formatter": "default",
            "filename": filename,
        }
    for name, filename in separate.items():
        loggers[name] = {
            "handlers": ["stdout", file_handlers[filename]],
            "level": level,
            "propagate": False,
        }
    return {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "default": {"format": log_format},
            "stdout": {"format": stdout_format},
        },
        "handlers": handlers,
        "loggers": loggers,
        "root": {"handlers": ["stdout", "file"], "level": "INFO"},
    }
