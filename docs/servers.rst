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

*systemctl stop* and *systemctl restart* stop and restart it. The messages on stdout go to the journal (*journalctl -u dbimport-rest-server*). systemd also runs in WSL 2 when */etc/wsl.conf* has *systemd=true* in its [boot] section.
