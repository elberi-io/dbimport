-- jdbc
select max(id) from orders;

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
  "\"jdbc:mysql://source.example:3306/sourcedb\"",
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
  "select min(id), max(id) from orders",
  "--query",
  "select `id`, `customer`, `updated`, `order date` as `order_date` from orders where $CONDITIONS and id <= 1000 and customer <> 'test' and id > 500 "
];

-- jdbc
select count(1) from orders where id <= 1000 and customer <> 'test' ;

-- jdbc
select count(1) from orders where id <= 1000 and customer <> 'test' and id > 500 ;

-- hive
select count(1) as rowcount from `testdb`.`orders` limit 1;

