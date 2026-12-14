-- jdbc
select max(updated) from orders;

-- jdbc
select min(id), max(id) from orders;

-- spark read
format("jdbc")
  .option("driver", "com.mysql.jdbc.Driver")
  .option("url", "jdbc:mysql://source.example:3306/sourcedb")
  .option("dbtable", "(select `id`, `customer`, `updated` from orders where updated <= STR_TO_DATE('2026-06-01 10:00:00.123456', '%Y-%m-%d %H:%i:%s') and updated > STR_TO_DATE('2026-05-01 00:00:00.000000', '%Y-%m-%d %H:%i:%s') ) orders")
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

-- jdbc
select count(1) from orders where updated <= STR_TO_DATE('2026-06-01 10:00:00.123456', '%Y-%m-%d %H:%i:%s') and updated > STR_TO_DATE('2026-05-01 00:00:00.000000', '%Y-%m-%d %H:%i:%s') ;

-- jdbc
select count(1) from orders where updated <= STR_TO_DATE('2026-06-01 10:00:00.123456', '%Y-%m-%d %H:%i:%s') and updated > STR_TO_DATE('2026-05-01 00:00:00.000000', '%Y-%m-%d %H:%i:%s') ;

-- hive
select count(1) as rowcount from `testdb`.`orders` where `updated` <= '2026-06-01 10:00:00.123456' and `updated` > '2026-05-01 00:00:00.000000' ;

