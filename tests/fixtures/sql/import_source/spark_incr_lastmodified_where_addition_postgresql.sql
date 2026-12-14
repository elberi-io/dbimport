-- jdbc
select max(updated) from "src"."orders";

-- jdbc
select min(id), max(id) from "src"."orders";

-- spark read
format("jdbc")
  .option("driver", "org.postgresql.Driver")
  .option("url", "jdbc:postgresql://source.example:5432/sourcedb")
  .option("dbtable", "(select \"id\", \"customer\", \"updated\" from \"src\".\"orders\" where updated <= TO_TIMESTAMP('2026-06-01 10:00:00.123456', 'YYYY-MM-DD HH24:MI:SS.FF') and 'customer' <> 'test' and updated > TO_TIMESTAMP('2026-05-01 00:00:00.000000', 'YYYY-MM-DD HH24:MI:SS.FF') ) orders")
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
select count(1) from "src"."orders" where updated <= TO_TIMESTAMP('2026-06-01 10:00:00.123456', 'YYYY-MM-DD HH24:MI:SS.FF') and 'customer' <> 'test' ;

-- jdbc
select count(1) from "src"."orders" where updated <= TO_TIMESTAMP('2026-06-01 10:00:00.123456', 'YYYY-MM-DD HH24:MI:SS.FF') and 'customer' <> 'test' and updated > TO_TIMESTAMP('2026-05-01 00:00:00.000000', 'YYYY-MM-DD HH24:MI:SS.FF') ;

-- hive
select count(1) as rowcount from `testdb`.`orders` limit 1;

