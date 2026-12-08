-- hive
drop table if exists `testdb`.`orders`;

-- spark
create table hive.`testdb`.`orders` (`id` int COMMENT "Order number", `customer` varchar(50), `updated` timestamp COMMENT "Last change", datalake_import timestamp COMMENT "Import time from source database") USING iceberg COMMENT "Orders of the shop" ;

