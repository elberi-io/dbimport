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
import logging.config
import os
import signal
import sys

from dbimport.cli.server_logging import logging_config
from dbimport.common import constants as constant
from dbimport.server import daemon
from dbimport.settings import get_settings

UNIT = "dbimport-main-server"


def print_help():
    print("Usage: ./mainServer <action> <options>")
    print("Actions:")
    print("  run                Run the DBImport Main server in the foreground")
    print("  noDaemon           Same as run (deprecated)")
    print("")
    print("Options:")
    print("  --help             Show this help message and exit")
    print("  -v, --debug        Turn on extensive debug output.")
    print("  -V, --version      Displays the version of DBImport")
    sys.exit(1)


def stop(signum, frame):
    sys.exit(0)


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
            f"mainServer {action} is no longer supported. The Main server runs "
            "in the foreground with 'mainServer run'; a service manager starts "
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
            "mainServer noDaemon is deprecated, use mainServer run",
            file=sys.stderr,
        )

    settings = get_settings().server

    if settings.distcp_separate_logs:
        dist_cp_files = {
            f"distCP-thread{thread_id}": f"distCP-thread{thread_id}.log"
            for thread_id in range(settings.distcp_threads)
        }
    else:
        dist_cp_files = {"distCP": "distCP.log"}
    atlas_files = {"atlasDiscovery": "atlasDiscovery.log"} | {
        f"atlasCrawler-thread{thread_id}": "atlasDiscovery.log"
        for thread_id in range(settings.atlas_threads)
    }

    logging.config.dictConfig(
        logging_config(
            os.path.join(settings.logdir, "dbimport_server.log"),
            debug,
            debug_loggers=("server",),
            separate_files={
                name: os.path.join(settings.logdir, filename)
                for name, filename in (atlas_files | dist_cp_files).items()
            },
        )
    )

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    daemon.ServerDaemon().run()


def run() -> None:
    try:
        main(sys.argv[1:])
    except getopt.GetoptError:
        print_help()


if __name__ == "__main__":
    run()
