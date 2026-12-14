-- jdbc
select max(updated) from [sourcedb].[src].[orders];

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
  "\"jdbc:sqlserver://source.example:1433;database=sourcedb\"",
  "--username",
  "user",
  "--password-file",
  "file://<tempdir>/jdbc_passwd",
  "--num-mappers",
  "4",
  "--table",
  "orders",
  "--delete-target-dir",
  "--split-by",
  "id",
  "--boundary-query",
  "select min(id), max(id) from [sourcedb].[src].[orders]",
  "--where",
  "updated <= CONVERT(datetime, '2026-06-01 10:00:00.123', 121) and updated > CONVERT(datetime, '2026-05-01 00:00:00.000000', 121) ",
  "--",
  "--schema",
  "src"
];

-- jdbc
select count_big(1) from [sourcedb].[src].[orders] where updated <= CONVERT(datetime, '2026-06-01 10:00:00.123', 121) ;

-- jdbc
select count_big(1) from [sourcedb].[src].[orders] where updated <= CONVERT(datetime, '2026-06-01 10:00:00.123', 121) and updated > CONVERT(datetime, '2026-05-01 00:00:00.000000', 121) ;

-- hive
select count(1) as rowcount from `testdb`.`orders` limit 1;

