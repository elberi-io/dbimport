-- hive
create table `etl_import_staging`.`testdb__orders__staging__pkonly__deleted` (`id` bigint COMMENT "Order number") COMMENT "Orders of the shop" STORED AS ORC TBLPROPERTIES ('orc.compress'='ZLIB', 'transactional'='true', 'transactional_properties'='insert_only') ;

