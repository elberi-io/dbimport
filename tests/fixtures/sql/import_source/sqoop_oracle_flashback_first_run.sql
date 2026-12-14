-- jdbc
SELECT CURRENT_SCN FROM V$DATABASE;

-- jdbc
SELECT OLDEST_FLASHBACK_SCN FROM V$FLASHBACK_DATABASE_LOG;

-- jdbc
select "id", "customer", "updated" from "SRC"."ORDERS" VERSIONS BETWEEN SCN 100 AND 5000 WHERE VERSIONS_ENDTIME IS NULL AND (VERSIONS_OPERATION != 'D' OR VERSIONS_OPERATION IS NULL) AND 1 = 0;

-- jdbc
SELECT CURRENT_SCN FROM V$DATABASE;

-- jdbc
SELECT OLDEST_FLASHBACK_SCN FROM V$FLASHBACK_DATABASE_LOG;

-- subprocess
[
  "sqoop",
  "import",
  "-D",
  "mapreduce.job.user.classpath.first=true",
  "-D",
  "mapreduce.job.queuename=default",
  "-D",
  "oraoop.disabled=true",
  "-D",
  "yarn.timeline-service.enabled=false",
  "-D",
  "org.apache.sqoop.splitter.allow_text_splitter=False",
  "-D",
  "sqoop.parquet.logical_types.decimal.enable=false",
  "-D",
  "sqoop.avro.logical_types.decimal.enable=false",
  "--class-name",
  "dbimport",
  "--fetch-size=10000",
  "--as-parquetfile",
  "--compress",
  "--compression-codec",
  "snappy",
  "--target-dir",
  "/apps/dbimport/testdb/orders/data",
  "--outdir",
  "<tempdir>",
  "--connect",
  "\"jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=source.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sourcedb)))\"",
  "--username",
  "user",
  "--password-file",
  "file://<tempdir>/jdbc_passwd",
  "--num-mappers",
  "4",
  "--delete-target-dir",
  "--split-by",
  "id",
  "--boundary-query",
  "select min(id), max(id) from \"SRC\".\"ORDERS\"",
  "--query",
  "select \"VERSIONS_OPERATION\" as \"datalake_flashback_operation\", \"VERSIONS_STARTSCN\" as \"datalake_flashback_startscn\", \"id\", \"customer\", \"updated\" from \"SRC\".\"ORDERS\" VERSIONS BETWEEN SCN 100 AND 5000 WHERE VERSIONS_ENDTIME IS NULL AND (VERSIONS_OPERATION != 'D' OR VERSIONS_OPERATION IS NULL) AND $CONDITIONS "
];

-- jdbc
SELECT OLDEST_FLASHBACK_SCN FROM V$FLASHBACK_DATABASE_LOG;

-- jdbc
SELECT COUNT(1) FROM "SRC"."ORDERS" VERSIONS BETWEEN SCN 100 AND 5000 WHERE VERSIONS_ENDTIME IS NULL AND (VERSIONS_OPERATION != 'D' OR VERSIONS_OPERATION IS NULL);

-- jdbc
SELECT OLDEST_FLASHBACK_SCN FROM V$FLASHBACK_DATABASE_LOG;

-- jdbc
SELECT COUNT(1) FROM "SRC"."ORDERS" VERSIONS BETWEEN SCN 100 AND 5000 WHERE VERSIONS_ENDTIME IS NULL AND (VERSIONS_OPERATION != 'D' OR VERSIONS_OPERATION IS NULL);

-- hive
select count(1) as rowcount from `testdb`.`orders` limit 1;

