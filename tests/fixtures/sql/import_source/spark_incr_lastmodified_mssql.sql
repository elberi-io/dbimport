-- jdbc
select max(updated) from [sourcedb].[src].[orders];

-- jdbc
select min(id), max(id) from [sourcedb].[src].[orders];

-- spark read
format("jdbc")
  .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
  .option("url", "jdbc:sqlserver://source.example:1433;database=sourcedb")
  .option("dbtable", "(select \"id\", \"customer\", \"updated\" from [sourcedb].[src].[orders] where updated <= CONVERT(datetime, '2026-06-01 10:00:00.123', 121) and updated > CONVERT(datetime, '2026-05-01 00:00:00.000000', 121) ) orders")
  .option("user", "user")
  .option("password", "<password>")
  .option("fetchsize", "10000")
  .option("partitionColumn", "\"id\"")
  .option("lowerBound", 1)
  .option("upperBound", 1000)
  .option("numPartitions", 4)
  .load();

-- spark write
mode("overwrite")
  .format("orc")
  .save("/apps/dbimport/testdb/orders/data");

-- spark read
format("orc")
  .load("/apps/dbimport/testdb/orders/data");

-- subprocess
[
  "hdfs",
  "dfs",
  "-du",
  "-s",
  "/apps/dbimport/testdb/orders/data"
];

-- jdbc
select count_big(1) from [sourcedb].[src].[orders] where updated <= CONVERT(datetime, '2026-06-01 10:00:00.123', 121) ;

-- jdbc
select count_big(1) from [sourcedb].[src].[orders] where updated <= CONVERT(datetime, '2026-06-01 10:00:00.123', 121) and updated > CONVERT(datetime, '2026-05-01 00:00:00.000000', 121) ;

-- hive
select count(1) as rowcount from `testdb`.`orders` limit 1;

