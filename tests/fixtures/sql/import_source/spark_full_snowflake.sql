-- jdbc
select count(1) from "src"."orders";

-- jdbc
select min(id), max(id) from "src"."orders";

-- spark read
format("jdbc")
  .option("driver", "net.snowflake.client.jdbc.SnowflakeDriver")
  .option("url", "jdbc:snowflake://account.snowflakecomputing.com/?db=sourcedb&warehouse=wh")
  .option("dbtable", "(select \"id\", \"customer\", \"updated\" from \"src\".\"orders\") orders")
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

