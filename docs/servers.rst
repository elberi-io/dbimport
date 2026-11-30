Running the servers
===================

The DBImport servers run in the foreground and end when they get SIGTERM (or Ctrl+C). A service manager starts, stops and restarts them; this page shows a systemd unit (ADR-0008).

REST server
-----------

*restServer run* starts the REST server. The installed command *dbimport-rest-server run* is the same. The settings come from the [Server] section of the configuration file:

- *restServer_address* and *restServer_port*: where the server listens.
- *restServer_workers*: the number of worker processes. A worker that dies is started again.
- *restServer_keyfile* and *restServer_certfile*: the TLS key, without a passphrase, and the certificate. A relative path is read from the working directory of the server. The server does not start without them.
- *logdir*: the directory of the log files.

On SIGTERM the server stops taking new connections and gives open requests 30 seconds to finish. Before the workers start, it loads the key and the certificate and connects to the configuration database once, and ends with an error if either fails.

The server writes its messages to stdout and to *restServer.log* in *logdir*, and the access log to stdout and to *restServer_access.log*. When logrotate moves a log file, the server opens a new one. *restServer run --debug* logs more detail from the REST server and uvicorn.

The actions *start*, *stop*, *restart* and *status* of earlier versions end with an error; use the service manager instead. *restServer noDaemon* still works like *run* and prints a warning; it will be removed in a later release.

Main server
-----------

*mainServer run* starts the main server. The installed command *dbimport-main-server run* is the same. It runs the Atlas discovery and copies data between DBImport instances with *distCP_threads* DistCP threads; the settings are in the [Server] section of the configuration file.

On SIGTERM (or Ctrl+C) the server ends at once. A copy that was running starts again at the next start. The server does not stop *distcp* commands that are still running; systemd stops them together with the service.

The server writes its messages to stdout and to *dbimport_server.log* in *logdir*, the Atlas discovery to *atlasDiscovery.log* and the DistCP threads to *distCP.log*, or to one *distCP-thread<N>.log* per thread when *distCP_separate_logs* is true; these go to stdout too. When logrotate moves a log file, the server opens a new one. *mainServer run --debug* logs more detail from the main server, the Atlas discovery and the DistCP threads.

As for the REST server, *start*, *stop*, *restart* and *status* end with an error, and *mainServer noDaemon* still works like *run* and prints a warning.

systemd
-------

Save this unit as */etc/systemd/system/dbimport-rest-server.service* and change the user, the paths and the Python environment to those of your installation. *WorkingDirectory* is where relative paths in the configuration file, such as the default *host.key* and *host.cert*, are read from; with absolute paths it is not needed::

        [Unit]
        Description=DBImport REST server
        After=network-online.target
        Wants=network-online.target

        [Service]
        Type=exec
        User=dbimport
        WorkingDirectory=/usr/local/dbimport/conf
        Environment=DBIMPORT_HOME=/usr/local/dbimport
        Environment=DBIMPORT_CONFIGFILE=/usr/local/dbimport/conf/dbimport.cfg
        ExecStart=/usr/local/dbimport/.venv/bin/dbimport-rest-server run
        Restart=on-failure

        [Install]
        WantedBy=multi-user.target

Then load it, start the server now and at every boot, and check it::

        systemctl daemon-reload
        systemctl enable --now dbimport-rest-server
        systemctl status dbimport-rest-server

The unit of the main server, */etc/systemd/system/dbimport-main-server.service*, is the same with another description and command. Its *WorkingDirectory* is for relative paths such as the default Kerberos *keytab.file*; the credential keys (*private_key*, *public_key*) are read from *DBIMPORT_HOME*::

        [Unit]
        Description=DBImport main server
        After=network-online.target
        Wants=network-online.target

        [Service]
        Type=exec
        User=dbimport
        WorkingDirectory=/usr/local/dbimport/conf
        Environment=DBIMPORT_HOME=/usr/local/dbimport
        Environment=DBIMPORT_CONFIGFILE=/usr/local/dbimport/conf/dbimport.cfg
        ExecStart=/usr/local/dbimport/.venv/bin/dbimport-main-server run
        Restart=on-failure

        [Install]
        WantedBy=multi-user.target

Load and start it in the same way, with *dbimport-main-server* as the name.

*systemctl stop* and *systemctl restart* stop and restart a server. The messages on stdout go to the journal (*journalctl -u dbimport-rest-server*, *journalctl -u dbimport-main-server*). systemd also runs in WSL 2 when */etc/wsl.conf* has *systemd=true* in its [boot] section.
