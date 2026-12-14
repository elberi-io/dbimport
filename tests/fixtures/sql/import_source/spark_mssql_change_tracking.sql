-- jdbc
select CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('[sourcedb].[src].[orders]')) AS MINVERSION;

-- jdbc
select min(id), max(id) from [sourcedb].[src].[orders];

-- spark read
format("jdbc")
  .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
  .option("url", "jdbc:sqlserver://source.example:1433;database=sourcedb")
  .option("dbtable", "(select \"CT\".\"SYS_CHANGE_VERSION\" as \"datalake_mssql_changetrack_version\", \"CT\".\"SYS_CHANGE_OPERATION\" as \"datalake_mssql_changetrack_operation\", \"CT\".\"id\", \"ST\".\"customer\", \"ST\".\"updated\" from [sourcedb].[src].[orders] as ST RIGHT OUTER JOIN CHANGETABLE(CHANGES [sourcedb].[src].[orders], 20 ) as CT ON \"CT\".\"id\" = \"ST\".\"id\") orders")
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
select count_big(1) from [sourcedb].[src].[orders];

