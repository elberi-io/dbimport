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

import getopt
import os
import ssl
import sys
from typing import Any

import uvicorn

from dbimport.common import constants as constant
from dbimport.settings import get_settings

APP = "dbimport.server.rest_server:app"
UNIT = "dbimport-rest-server"
GRACEFUL_SHUTDOWN_SECONDS = 30


def print_help():
    print("Usage: ./restServer <action> <options>")
    print("Actions:")
    print("  run                Run the DBImport REST server in the foreground")
    print("  noDaemon           Same as run (deprecated)")
    print("")
    print("Options:")
    print("  --help             Show this help message and exit")
    print("  -v, --debug        Turn on extensive debug output.")
    print("  -V, --version      Displays the version of DBImport")
    sys.exit(1)


def logging_config(logdir: str, debug: bool) -> dict[str, Any]:
    """Logging of the REST server as a logging.config.dictConfig dict.

    uvicorn applies it in every worker process. Messages go to stdout and
    to <logdir>/restServer.log, the access log to stdout and to
    <logdir>/restServer_access.log. The files are reopened when logrotate
    moves them. debug raises only the loggers restServer and uvicorn to
    DEBUG; the root logger stays at INFO, as libraries such as botocore
    log request and response bodies at DEBUG.
    """
    if debug:
        log_format = "%(asctime)s %(levelname)s %(name)s %(funcName)s - %(message)s"
    else:
        log_format = "%(asctime)s %(levelname)s - %(message)s"
    level = "DEBUG" if debug else "INFO"
    return {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {"default": {"format": log_format}},
        "handlers": {
            "stdout": {
                "class": "logging.StreamHandler",
                "formatter": "default",
                "stream": "ext://sys.stdout",
            },
            "file": {
                "class": "logging.handlers.WatchedFileHandler",
                "formatter": "default",
                "filename": os.path.join(logdir, "restServer.log"),
            },
            "access_file": {
                "class": "logging.handlers.WatchedFileHandler",
                "formatter": "default",
                "filename": os.path.join(logdir, "restServer_access.log"),
            },
        },
        "loggers": {
            "restServer": {"level": level},
            "uvicorn": {"level": level},
            "uvicorn.access": {
                "handlers": ["stdout", "access_file"],
                "level": level,
                "propagate": False,
            },
        },
        "root": {"handlers": ["stdout", "file"], "level": "INFO"},
    }


def main(argv):

    debug = False
    display_version = False
    action = ""

    if argv != []:
        try:
            action = sys.argv[1]
            opts, args = getopt.getopt(argv[1:], "vVh", ["version", "help", "debug"])
        except getopt.GetoptError:
            print_help()

        for opt, _arg in opts:
            if opt in ("-h", "--help"):
                print_help()
            elif opt in ("-V", "--version"):
                display_version = True
            elif opt in ("-v", "--debug"):
                debug = True

    if action in ("start", "stop", "restart", "status"):
        print(
            f"restServer {action} is no longer supported. The REST server runs "
            "in the foreground with 'restServer run'; a service manager starts "
            f"and stops it, for example systemd: systemctl {action} {UNIT}",
            file=sys.stderr,
        )
        sys.exit(1)

    if action not in ("run", "noDaemon"):
        print_help()

    if display_version:
        print(f"DBImport version: {constant.VERSION}")
        sys.exit(0)

    if action == "noDaemon":
        print(
            "restServer noDaemon is deprecated, use restServer run",
            file=sys.stderr,
        )

    settings = get_settings().server

    if not os.path.isfile(settings.restserver_keyfile):
        print(
            "The restServer keyfile cant be opened.\n"
            + "Please check the path in the configuration file for settings Server/restServer_keyfile"
        )
        sys.exit(1)

    if not os.path.isfile(settings.restserver_certfile):
        print(
            "The restServer certfile cant be opened.\n"
            + "Please check the path in the configuration file for settings Server/restServer_certfile"
        )
        sys.exit(1)

    # uvicorn loads them in each worker and restarts a worker that fails
    # there without end. The empty password makes an encrypted key fail
    # instead of asking for its passphrase.
    try:
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(
            settings.restserver_certfile, settings.restserver_keyfile, password=""
        )
    except OSError as error:
        print(
            f"The restServer keyfile and certfile cant be loaded: {error}\n"
            + "Please check the settings Server/restServer_keyfile and Server/restServer_certfile in the configuration file"
        )
        sys.exit(1)

    # Importing the app connects to the configuration database, so a
    # server that cannot reach it ends here instead of in every worker.
    from dbimport.server import rest_server  # noqa: F401

    uvicorn.run(
        APP,
        host=settings.restserver_address,
        port=settings.restserver_port,
        workers=settings.restserver_workers,
        ssl_keyfile=settings.restserver_keyfile,
        ssl_certfile=settings.restserver_certfile,
        log_config=logging_config(settings.logdir, debug),
        timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_SECONDS,
    )


def run() -> None:
    try:
        main(sys.argv[1:])
    except getopt.GetoptError:
        print_help()


if __name__ == "__main__":
    run()
