-- jdbc
select max(id) from orders;

-- jdbc
select min(updated), max(updated) from orders;

-- spark read
format("jdbc")
  .option("driver", "com.mysql.jdbc.Driver")
  .option("url", "jdbc:mysql://source.example:3306/sourcedb")
  .option("dbtable", "(select `id`, `customer`, `updated` from orders where id <= 1000 and id > 500 ) orders")
  .option("user", "user")
  .option("password", "<password>")
  .option("fetchsize", "10000")
  .option("partitionColumn", "`updated`")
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
select count(1) from orders where id <= 1000 ;

-- jdbc
select count(1) from orders where id <= 1000 and id > 500 ;

-- hive
select count(1) as rowcount from `testdb`.`orders` limit 1;

