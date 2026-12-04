Installing DBImport
===================

Installation
------------

To install DBImport, please follow the steps on this page. That will setup DBImport and make you able to import your first database in no time.

Download the source package from the latest release on the `GitHub release page <https://github.com/elberi-io/dbimport/releases>`_. Create a directory and unpack the file::

        mkdir /usr/local/dbimport
        cd /usr/local/dbimport
        tar -xf dbimport-VERSION.tar


There is a number of Python dependencies that needs to be in place before DBImport can start. DBImport supports Python 3.11. This needs Spark 3.4 or later on the cluster, as earlier Spark versions do not support Python 3.11. All required Python packages and their pinned versions are listed in *bin/requirements.txt*, which is generated from *uv.lock*.

Some of the packages are built from source during installation. This requires a C compiler and the Kerberos development headers, for example the *build-essential* and *libkrb5-dev* packages on Debian and Ubuntu, or the equivalent packages on other distributions.

**With uv**

`uv <https://docs.astral.sh/uv/>`_ creates the virtual environment *.venv* from the lock file and installs DBImport into it. If the host has no Python 3.11, uv installs one in the home directory of the user who runs it, and the environment uses it from there; so install as the user that runs DBImport, for example *dbimport*. Install uv (see its documentation for other ways), then create the environment without the development tools::

        curl -LsSf https://astral.sh/uv/install.sh | sh
        source $HOME/.local/bin/env
        uv sync --locked --no-dev

**With pip**

Create a virtual environment with Python 3.11 and activate it, then install the Python packages and DBImport itself::

        python3.11 -m venv .venv
        source .venv/bin/activate
        python -m pip install -r bin/requirements.txt
        python -m pip install --no-deps .

The last command builds DBImport with its build backend *uv_build*, which pip downloads from PyPI, and installs it into the environment: DBImport runs from there, not from the unpacked files. Use one virtual environment per DBImport installation. On a host without internet access, provide the *uv_build* wheel, or install a DBImport wheel built elsewhere (``uv build --wheel``) instead of the source directory. Some distributions, Ubuntu 24.04 for example, do not package Python 3.11; use uv there.

**Running the commands**

The commands in *bin* (*import*, *export*, *manage*, *setup*, ...) start with *python3* from the PATH, so run them with the environment activated. The same commands are also installed into the environment as *dbimport-import*, *dbimport-export*, *dbimport-manage*, *dbimport-setup* and so on, which work without activating it. Every command needs the environment variable *DBIMPORT_HOME*, the installation directory. *DBIMPORT_CONFIGFILE* names the configuration file (next section); without it, DBImport reads the template *conf/dbimport.cfg.dist*, not your copy::

        source /usr/local/dbimport/.venv/bin/activate
        export DBIMPORT_HOME=/usr/local/dbimport
        export DBIMPORT_CONFIGFILE=/usr/local/dbimport/conf/dbimport.cfg



Base configuration
------------------

The configuration file contains the settings that are required to connect databases, HDFS and such. Create it from the template in the *conf* directory and point *DBIMPORT_CONFIGFILE* at it::

        cp conf/dbimport.cfg.dist conf/dbimport.cfg

Before running any DBImport commands, this file needs to be configured. DBImport checks the whole file when a command starts: a missing required setting or a value of the wrong type (for example a port that is not a number) stops the command with a list of every problem. The Atlas settings and *airflow_alchemy_conn* are only needed when Atlas or the Airflow database integration is used, and a blank value of an optional setting counts as not set. A literal *%* in a value is written as *%%*. Any setting can also be given as an environment variable named *DBIMPORT_<SECTION>__<KEY>*, for example *DBIMPORT_DATABASE__MYSQL_PASSWORD*; it takes precedence over the file, which keeps passwords out of the file. The important settings that you must configure is the following

  - Section [Database], all settings starting with *mysql*. This is the connection to the DBImport configuration database.
  - Section [Kerberos]. *keytab* and *principal* need to point to a valid keytab file and the principal that it contains.
  - Section [Metastore]. *hive_metastore_alchemy_conn* must have a valid Alchemy connection string to the Hive Metastore SQL database.
  - Section [Hive]. *servers* (a list of *host:port*) and *kerberos_service_name* must be set against a Hive server with binary transport mode.
  - Section [Spark]. See "Support for Spark" further down on this page.
  - Section [Airflow]. *airflow_alchemy_conn* must have a valid Alchemy connection string to the Airflow SQL database. Only needed if Airflow integrations will be used
  - Section [Credentials]. Both public and private keys need to be valid. See SSL keys section further down on this side for more information.

.. note:: If the *hive_remove_locks_by_force* setting (in the configuration table) is set to 1, the user configured for the *hive_metastore_alchemy_conn* must have delete permissions to the *HIVE_LOCKS* table. Other than that, the user only requires select permissions. 

SSL keys
--------

As DBImport is saving connection details to all databases its importing from, this data needs to be encrypted and stored in a secure way. To do that, we have a privat/public keypair that encrypts and decrypts the credentials to the source system. These keys needs to be configured. Default configuration is to have them under the conf directory. This can be changed in the *dbimport.cfg* if needed. To create the keys with the default path, run the following command::

        openssl genrsa -out conf/dbimport_private_key.pem 8192
        openssl rsa -in conf/dbimport_private_key.pem -out conf/dbimport_public_key.pem -outform PEM -pubout

Once created, make sure that the unix permission only enabled the correct users to read these files.


Database Setup
--------------

As the configuration is all located in a MariaDB database, you need to create this database, give the DBImport user the permissions to create tables and then the *setup* tool will create the required tables in that database. We assume that you have a working MariaDB server as the setup of that is not part of this documentation. Create the database and the user with the names and password of *mysql_database*, *mysql_username* and *mysql_password* in the [Database] section, for example::

        CREATE DATABASE DBImport CHARACTER SET latin1;
        CREATE USER 'dbimport'@'%' IDENTIFIED BY 'PASSWORD';
        GRANT ALL ON DBImport.* TO 'dbimport'@'%';

.. note:: The configuration database must use *latin1* as its character set. With *utf8mb3* or *utf8mb4*, creating the schema fails with error 1071 (specified key was too long), because several primary keys exceed the InnoDB key length limit of 3072 bytes. This was verified with MariaDB 11.4.

Create the configuration schema running this command::

        bin/setup --createDB

Web UI
------

The web UI is built from *ui* with Node.js 22 or later and npm, and served by nginx with *bin/webServer*. Build it with::

        bin/setup --buildHTML

Copy *conf/webserver.cfg.dist* to *conf/webserver.cfg* and set *ssl_certificate* and *ssl_certificate_key* to the certificate and key of the host. The template uses */usr/local/dbimport* in all its paths; change them when DBImport is installed elsewhere. nginx serves the UI from *ui/dist* on port 5180 and passes the requests under */api* to the REST server on port 5188 of the same host (see :doc:`servers`). nginx writes its logs to */var/log/dbimport*; create that directory first, as described for the servers below, and start nginx as the user it belongs to. Start and stop it with *bin/webServer start* and *bin/webServer stop*.

The template is written for nginx 1.25.1 or later on Red Hat Enterprise Linux and similar distributions. Older nginx versions, such as 1.24 on Ubuntu 24.04, do not know the *http2* directive; remove that line there. *ssl_ciphers PROFILE=SYSTEM* uses the system-wide crypto policy of these distributions; on others, remove the line to use the defaults of nginx or set your own cipher list.

Database Configuration
----------------------

There is also global configuration stored inside the newly created database. These settings are stored in the *configuration* table. There is one value that is important to configure correct as it requires creation of a table in Hive if enabled. And that is *hive_validate_before_execution*. If this is set to 1 in *valueInt* column, it will do a *select ... group by ....* from the table configured by the *hive_validate_table* setting. Default value is *dbimport.validate_table*. To create this table, please run the following in Hive::

        create database dbimport
        create table dbimport.validate_table ( id integer, value string )
        insert into dbimport.validate_table (id, value) values (1, 'Hive'), (2, 'LLAP'), (3, 'is'), (4, 'working'), (5, 'fine')

DBImport uses staging databases for creating of Import Tables and Temporary Export Tables. These databases needs to exist before running import and/or exports. The name of the databases are configured by the *import_staging_database* and the *export_staging_database*. To create the default databases, please run the following in Hive::

        create database etl_import_staging
        create database etl_export_staging

JDBC Driver location
--------------------

In order to connect to a specific database type, the path to the JDBC JAR file must be updated. Inside the *jdbc_connections_drivers* table you will find the supported database types with the JDBC driver name and the classpath data. For a new and fresh installation of DBImport the *classpath* will be 'add path to JAR file'. This is obviously not correct and needs to up update to point to the full path of the jar file that includes the driver specified in the *driver* column. Enter the correct path to your jar file and also make sure that sqoop have these files in its classpath. 

Thats it. DBImport is now installed and ready for usage. If this is your first time working with DBImport, the :doc:`quickstart` guide can help you to get up to speed fast.

Support for Spark
-----------------

If you are planning to use Spark there might be an incompatibility problem with python2 vs python3 and the topology script file in HDFS. 

.. note:: If you see the error ** SyntaxError: Missing parentheses in call to 'print'. Did you mean print(rack)?** when using the spark tool in DBImport, you know that you will have to fix this

The usual way to change this is the following

  - change the *net.topology.script.file.name* to another filename in core-site.xml. In this example we will use */etc/hadoop/conf/custom_topology_script.py*
  - cp /etc/hadoop/conf/ topology_script.py /etc/hadoop/conf/custom_topology_script.py
  - Change the first row from “#!/usr/bin/env python” to “#!/usr/bin/python2”
  - Make the same change on all nodes in the cluster. 
  - Restart affected services (HDFS, Yarn and so on)

.. note:: If you don't want to create a separate topology file and configuration, you can of course just change the first row in the default topology file on all nodes in the cluster

Once that is changed, you need to update the Spark settings in the configuration file. These two different versions have been tested and works on HDP 2.6.5 and HDP 3.1.4

Verified Spark settings for HDP 2.6.5::

        path_append = /usr/hdp/current/spark2-client/python/, /usr/hdp/current/spark2-client/python/lib/py4j-0.10.6-src.zip
        jar_files =
        py_files = /usr/hdp/current/spark2-client/python/lib/py4j-src.zip
        master = yarn
        deployMode = client
        yarnqueue = default
        dynamic_allocation = true
        executor_memory = 2688M
        hdp_version = 2.6.5.0-292
        hive_library = HiveContext

Verified Spark settings for HDP 3.1.4::

        path_append = /usr/hdp/current/spark2-client/python/, /usr/hdp/current/spark2-client/python/lib/py4j-0.10.7-src.zip, /usr/hdp/current/hive_warehouse_connector/pyspark_hwc-1.0.0.3.1.4.0-315.zip
        jar_files = /usr/hdp/current/hive_warehouse_connector/hive-warehouse-connector-assembly-1.0.0.3.1.4.0-315.jar
        py_files = /usr/hdp/current/hive_warehouse_connector/pyspark_hwc-1.0.0.3.1.4.0-315.zip
        master = yarn
        deployMode = client
        yarnqueue = default
        dynamic_allocation = true
        executor_memory = 2688M
        hdp_version = 3.1.4.0-315
        hive_library = HiveWarehouseSession

Verified Spark settings for CDP 7.1.7 SP1::

        path_append = /opt/cloudera/parcels/CDH/lib/spark/python, /opt/cloudera/parcels/CDH-7.1.7-1.cdh7.1.7.p1000.24102687/lib/spark/python/lib/py4j-0.10.7-src.zip, /opt/cloudera/parcels/CDH-7.1.7-1.cdh7.1.7.p1000.24102687/lib/hive_warehouse_connector/pyspark_hwc-1.0.0.7.1.7.1000-141.zip
        jar_files = /opt/cloudera/parcels/CDH-7.1.7-1.cdh7.1.7.p1000.24102687/jars/hive-warehouse-connector-assembly-1.0.0.7.1.7.1000-141.jar
        py_files = /opt/cloudera/parcels/CDH-7.1.7-1.cdh7.1.7.p1000.24102687/lib/hive_warehouse_connector/pyspark_hwc-1.0.0.7.1.7.1000-141.zip
        master = yarn
        deployMode = client
        yarnqueue = default
        dynamic_allocation = true
        executor_memory = 2688M
        hdp_version = 7.1.7.1000-141
        hive_library = HiveWarehouseSession

*Spark support for AWS S3 exports*

if you are planning to use AWS S3 exports, you need to add the jar files to the Spark configuration. The two files needed is *hadoop-aws-VERSION.jar* and *aws-java-sdk-s3-VERSION.jar*. For the CDP 7.1.7 SP1 example above, replace the jar_files row with the following row:: 

        jar_files = /opt/cloudera/parcels/CDH-7.1.7-1.cdh7.1.7.p1000.24102687/jars/hive-warehouse-connector-assembly-1.0.0.7.1.7.1000-141.jar, /opt/cloudera/parcels/CDH-7.1.7-1.cdh7.1.7.p1000.24102687/jars/hadoop-aws-3.1.1.7.1.7.1000-141.jar, /opt/cloudera/parcels/CDH-7.1.7-1.cdh7.1.7.p1000.24102687/jars/aws-java-sdk-s3-1.12.124.jar

*Python version for Spark*

Both the local DBImport code and the spark code must run with the same python version. In order to do so, set the PYSPARK_PYTHON variable to the python version you are running before you execute the import or exports::

    export PYSPARK_PYTHON=python3.6

Support for Spark3
------------------

The most obvious activity to enable Spark3 is to of course install Spark3 in the cluster. If you are using CDP, Spark3 is available as a separate Parcel and will be installed in parallel with Spark2, both being active in the cluster at the same time. Once Spark3 is installed, you need to tell DBImport to use the jar files from Spark3 instead of Spark2.

Verified Spark settings for CDP 7.1.8::

        path_append = /opt/cloudera/parcels/SPARK3/lib/spark3/python, /opt/cloudera/parcels/SPARK3/lib/spark3/python/lib/py4j-0.10.9.5-src.zip, /opt/cloudera/parcels/SPARK3/lib/hwc_for_spark3/pyspark_hwc-spark3-1.0.0.3.3.7180.5-1.zip
        jar_files = /opt/cloudera/parcels/SPARK3/lib/hwc_for_spark3/hive-warehouse-connector-spark3-assembly-1.0.0.3.3.7180.5-1.jar
        py_files = /opt/cloudera/parcels/SPARK3/lib/hwc_for_spark3/pyspark_hwc-spark3-1.0.0.3.3.7180.5-1.zip

        master = yarn
        deployMode = client
        yarnqueue = default
        dynamic_allocation = true
        executor_memory = 2688M
        hdp_version = 7.1.8.11-3 
        hive_library = HiveWarehouseSession


Iceberg
-------

.. note:: Iceberg support is in tech-preview state and haven't been used as much in a stable production environment as normal imports have. Please keep this in mind when using it.

As Iceberg isn’t fully supported yet by CDP Private Cloud Base Edition, we need to manually install Iceberg and enable support for it. Download the Iceberg spark jar from Apache Iceberg homepage and upload that jar file to all nodes in the cluster. During development of Iceberg support in DBImport, the file and version used together with CDP 7.1.8 was *iceberg-spark-runtime-3.3_2.12-1.1.0.jar*.
To enable DBImport to use Iceberg file format, you need to add the jar file to the *[Spark] jar_files* configuration in the config file.

Verified Spark settings for CDP 7.1.8 with Iceberg::

        path_append = /opt/cloudera/parcels/SPARK3/lib/spark3/python, /opt/cloudera/parcels/SPARK3/lib/spark3/python/lib/py4j-0.10.9.5-src.zip, /opt/cloudera/parcels/SPARK3/lib/hwc_for_spark3/pyspark_hwc-spark3-1.0.0.3.3.7180.5-1.zip
        jar_files = /opt/cloudera/parcels/SPARK3/lib/hwc_for_spark3/hive-warehouse-connector-spark3-assembly-1.0.0.3.3.7180.5-1.jar, /opt/datalake/jars/iceberg-spark-runtime-3.3_2.12-1.1.0.jar
        py_files = /opt/cloudera/parcels/SPARK3/lib/hwc_for_spark3/pyspark_hwc-spark3-1.0.0.3.3.7180.5-1.zip

Due to a limitation in CDP regarding TEZ-4248 implementation, CDP Private Cloud Base Edition cant access the Iceberg tables through Hive. But Impala and direct spark access works fine. Regardless of Hive working or not, the following settings must be enabled in the HiveServer2 in CDP for Iceberg to work even with Impala.

====================================== ===========================================================================================
hive.vectorized.execution.enabled      false
iceberg.engine.hive.enabled            true
tez.mrreader.config.update.properties  hive.io.file.readcolumn.names,hive.io.file.readcolumn.ids
====================================== ===========================================================================================



Atlas
--------------------

There are three things you need to configure in order to use the Atlas integration.

.. note:: DBImport requires Atlas version 1.1.0 or higher

**DBImport configuration file**

In the configuration file for DBImport, you need to specify the address to the Atlas server. If Atlas is running with SSL, you also need to configure the certificate path for the CA file. See the default configuration file for syntax on these properties.

**Atlas Schema**

DBImport uses it’s own schema in Atlas. This needs to be created manually. The json file for the schema is located under *atlas/dbimportProcess.json*. In order to create the schema, run the following commands in a session where you have a valid Kerberos ticket with admin permission in Atlas::

        curl --negotiate -u : -i -X POST -H 'Content-Type: application/json' -H 'Accept: application/json' "https://<ATLAS SERVER HOSTNAME>:<PORT>/api/atlas/v2/types/typedefs" -d "@<FULL_PATH_TO_DBIMPORT>/atlas/dbimportProcess.json"

**Atlas process Pictures**

To get the correct representation of the DBImport Lineage in Atlas, you need to copy the DBImport icon into the Atlas Server directory for lineage icons. The picture is located under *atlas/ DBImport_Process.png*. The target directory is *server/webapp/atlas/img/entity-icon* under Atlas installation directory. Example

HDP::

        cp /usr/local/dbimport/atlas/DBImport_Process.png /usr/hdp/current/atlas-server/server/webapp/atlas/img/entity-icon

CDP/CDH::

        cp /usr/local/dbimport/atlas/DBImport_Process.png /opt/cloudera/parcels/CDH/lib/atlas/server/webapp/atlas/img/entity-icon



DBImport Server
--------------------

The server part of DBImport (*mainServer*) handles Atlas auto discovery of remote RDBMS schemas and the asynchronous copy of data between two or more DBImport instances. The REST server (*restServer*) answers the requests of the web UI. Both run in the foreground under a service manager; :doc:`servers` describes how to run them and gives systemd units.

The servers write their log files to the directory *logdir* in the [Server] section of the configuration file. Create it and give it to the user running the servers. For the default user and path, the following can be used::

        mkdir /var/log/dbimport
        chown dbimport /var/log/dbimport
        chmod 700 /var/log/dbimport

**distcp configuration for multi instance ingestion**

The DBImport server uses *distcp* in the background to copy files between Hadoop clusters. This is done in parallel and the number of parallel sessions in controlled by the *distCP_threads* under the [Server] section in the configuration file. 

If the number of *distcp* commands running in parallel gets to high, the log file will be hard to read as the output come in one file. This behavior can be changed so that each thread log in its own file. *distCP_separate_logs* controls this.


Upgrading
--------------------

In order to upgrade DBImport, all files from the source package needs to be replaced with new versions. Then install the Python packages and DBImport itself again, as during the installation, so that the environment runs the new version: *uv sync --locked --no-dev*, or with pip in the activated environment::

        python -m pip install -r bin/requirements.txt
        python -m pip install --no-deps .

Many versions also needs a configuration database schema upgrade. To be sure that you are on the last schema for the configuration database, please run the following after upgrading::

        bin/setup --upgradeDB

This command will only upgrade the schema if it's not in the last version. So it's safe to run it even if there are no new schema.

It also adds new keys to the *configuration* table with their default values and sets the description of every key to the text of the installed version, also a description you changed. The values of existing keys are not changed.

There might also be changes in the *conf/dbimport.cfg* configuration file. Please compare your local version with the default config file available in the release. If you are missing certain settings in your local configuration, please add those. DBImport checks the whole file when a command starts, so a missing required setting stops every command, also one that does not use the setting, with a list of the missing settings.

If you deploy DAGs to another DBImport instance (*deploy --deployTarget*), upgrade that instance too: *deploy* stops with an error while the two configuration databases are at different schema revisions.

To go back to an earlier version of DBImport, run *setup --downgradeDB* with the newer version first, once for each schema revision that the newer version added. Each run undoes one revision; it does not go below the schema of 1.00.006.

Upgrading from 1.00.006
~~~~~~~~~~~~~~~~~~~~~~~

The versions after 1.00.006 change how DBImport is installed, configured and started, store and send times in UTC, and rename the fields of the REST API. Upgrade in this order:

1. Stop the servers and take a backup of the configuration database.
2. Replace the files and install DBImport into a virtual environment as described under "Installation" above; set *DBIMPORT_HOME* and *DBIMPORT_CONFIGFILE*.
3. Compare the configuration file with *conf/dbimport.cfg.dist* (see "Configuration file" below).
4. Run *bin/setup --upgradeDB --localTimeZone=ZONE* (see "Configuration database" below).
5. Start the servers from a service manager (see "Servers and logs" below and :doc:`servers`), and build the web UI again (see "Web UI" below).
6. Change the programs that call the REST API or read the statistics (see "REST API" and "Statistics and DAG documents" below).
7. Upgrade the other DBImport instances you deploy DAGs to.

When upgrading from a version before 1.0.0: upgrade to 1.00.006 first and run *setup --upgradeDB* with it. The versions after 1.00.006 start the schema history with the schema of 1.00.006 and stop with an error on an older configuration database.

**Configuration file**

DBImport reads the configuration file once when a command starts and checks all of it: a missing required setting or a value of the wrong type stops the command with one line per problem, also when the command does not use the setting. Before, a setting failed only when the code that read it ran. Settings that are true or false accept *true*, *false*, *yes*, *no*, *1* and *0*; other values stop the command (before, every value other than *true* counted as false). An invalid *airflow_mode* or *spark_major_version* also stops it. Settings can be given as environment variables (see "Base configuration" above). The *pidfile* setting in the [Server] section is no longer used and can be removed.

**Configuration database**

Versions after 1.00.006 store the times of the configuration database in UTC (ADR-0007). Before, DBImport wrote them in the local time zone of the host it ran on, and the database does not record that zone. The first *setup --upgradeDB* after that change converts the stored times and needs the zone they were written in; without it, it stops with an error before it changes a stored time::

        bin/setup --upgradeDB --localTimeZone=Europe/Stockholm

Use the zone the DBImport hosts ran in. The conversion rewrites every time column, which takes long on large statistics tables; take a backup of the configuration database first. Times written in the hour that repeats when daylight saving time ends are taken as the earlier of the two. Three columns took their value from the database server's clock (*copy_async_status.last_status_update* when a copy is queued, *json_to_send.create_time* and *auto_discovered_tables.discovery_time*); they are converted with the same zone, so a database server in another time zone than the DBImport hosts leaves them off by the difference. Going back with *setup --downgradeDB* needs the same option and converts the times back; it stops without a change when two times of a key column would become the same local time.

The upgrade also corrects the comments of 81 columns and 11 tables (see :doc:`database`); nothing else in the schema of 1.00.006 changes.

**Servers and logs**

*restServer* and *mainServer* run in the foreground only in versions after 1.00.006 (ADR-0008): start them with *restServer run* and *mainServer run* from a service manager such as systemd (see :doc:`servers`). Their actions *start*, *stop*, *restart* and *status* end with an error. gunicorn and the daemons package are no longer used.

The REST server writes its messages to *restServer.log*, which stayed empty before, and logs them as *restServer* instead of *gunicorn.error*. The main server writes its messages to stdout too, and messages of the code it shares with the commands, such as the configuration database code, now reach *dbimport_server.log*.

**Web UI**

The code moved from *bin/* into the *dbimport* package and the web UI from *bin/Server/html* to *ui*. Change *root* in *conf/webserver.cfg* to */usr/local/dbimport/ui/dist* (see *conf/webserver.cfg.dist*) and build the UI again with *setup --buildHTML*. Search favourites saved in the browser are gone and need to be saved again, and bookmarked links with search filters open the unfiltered list.

**REST API**

The REST API uses snake_case names in versions after 1.00.006 (ADR-0009): the fields of every request and response (*importPhaseType* is now *import_phase_type*), nine paths such as */users/createUser* (now */users/create_user*) and */connection/testConnection/{connection}* (now */connection/test_connection/{connection}*), and the query parameters *listOnlyName* and *includeColumns* (now *list_only_name* and *include_columns*). Programs that call the REST API need the new names: a request that still has an old name, or any other unknown field, gets HTTP 422. The */docs* page of the REST server lists the new names.

Other changes for programs that call the REST API:

- A request body is read as JSON only with the header *Content-Type: application/json*; a body without it fails validation.
- Times are UTC with an offset, as described under "Statistics and DAG documents"; an update with a time without an offset, such as *2026-06-01 12:00:00*, gets HTTP 400.
- Requests that answered a bare HTTP 500 get a status that names the problem, and nothing is saved: 422 for a value the database cannot store, a value outside the allowed list, a task connection or connection environment that does not exist, or a missing *last_update_from_hive* of an export column; 401 for a login with an unknown user; 409 for deleting a connection that Airflow tasks still use, and for saving a DAG under a name that a DAG of another type has (before 400 with a bare text); 503 while the configuration database cannot be reached (before also 401).
- *POST /connection* takes times only as *HH:MM* or *HH:MM:SS* and answers 400 for other forms.
- *retry_exponential_backoff* of export and custom DAGs is *true* or *false* (before *1* or *0*).
- *GET /export/connection* returns the time of the last export for every connection.

**Statistics and DAG documents**

The times DBImport sends are UTC too, written as ISO 8601 with the offset (*2026-06-01T10:00:00+00:00*): the statistics documents (see :doc:`statistics`), the Airflow DAG document and the REST API; the Atlas lineage keeps its format with a *Z* and now gets UTC. Programs that read these times or send them back need that format. The start and statistics documents of *merge* imports send *history: false* and no history table (before *true* and the history table names).
