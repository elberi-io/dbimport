-- hive
drop table if exists `testdb`.`orders`;

-- hive
create table `testdb`.`orders` (`id` bigint COMMENT "Order number", `customer` varchar(50), `updated` timestamp COMMENT "Last change", datalake_import timestamp COMMENT "Import time from source database") COMMENT "Orders of the shop" STORED AS ORC TBLPROPERTIES ('orc.compress'='ZLIB', 'transactional'='true', 'transactional_properties'='insert_only') ;

