-- jdbc
select count(1) from orders where customer <> 'test';

-- jdbc
select min(id), max(id) from orders;

-- spark read
format("jdbc")
  .option("driver", "com.mysql.jdbc.Driver")
  .option("url", "jdbc:mysql://source.example:3306/sourcedb")
  .option("dbtable", "(select `id`, `customer`, `updated` from orders where customer <> 'test') orders")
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

