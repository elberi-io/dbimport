-- hive
drop table if exists `testdb`.`orders`;

-- spark
create table hive.`testdb`.`orders` (`id` bigint COMMENT "Order number", `customer` string, `updated` timestamp COMMENT "Last change", datalake_import timestamp COMMENT "Import time from source database") USING iceberg COMMENT "Orders of the shop" ;

