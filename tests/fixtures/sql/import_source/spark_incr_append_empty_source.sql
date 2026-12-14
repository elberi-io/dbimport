-- jdbc
select max(id) from orders;

-- jdbc
select count(1) from orders;

-- subprocess
[
  "hdfs",
  "dfs",
  "-rm",
  "-r",
  "-skipTrash",
  "/apps/dbimport/testdb/orders/data"
];

-- subprocess
[
  "hdfs",
  "dfs",
  "-mkdir",
  "/apps/dbimport/testdb/orders/data"
];

