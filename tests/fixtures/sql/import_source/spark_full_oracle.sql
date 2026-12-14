-- jdbc
select count(1) from "SRC"."ORDERS";

-- jdbc
select min(id), max(id) from "SRC"."ORDERS";

-- spark read
format("jdbc")
  .option("driver", "oracle.jdbc.driver.OracleDriver")
  .option("url", "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=source.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sourcedb)))")
  .option("dbtable", "(select \"id\", \"customer\", \"updated\" from \"SRC\".\"ORDERS\") orders")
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

