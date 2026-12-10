-- hive
alter table `testdb`.`orders` change column `customer` `customer` varchar(50) comment "";

-- hive
alter table `testdb`.`orders` change column `id` `id` bigint comment "Order number";

