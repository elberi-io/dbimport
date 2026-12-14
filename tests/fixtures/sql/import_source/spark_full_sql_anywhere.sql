-- jdbc
select count(1) from src.orders;

-- jdbc
select min(id), max(id) from orders;

-- spark read
format("jdbc")
  .option("driver", "com.sybase.jdbc4.jdbc.SybDriver")
  .option("url", "jdbc:sybase:Tds:source.example:2638")
  .option("dbtable", "(select `id`, `customer`, `updated` from orders) orders")
  .option("user", "user")
  .option("password", "<password>")
  .option("fetchsize", "10000")
  .option("partitionColumn", "`id`")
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

