-- hive
drop table if exists `etl_import_staging`.`testdb__orders__staging__pkonly__deleted`;

-- spark
create table hive.`etl_import_staging`.`testdb__orders__staging__pkonly__deleted` (`id` bigint COMMENT "Order number") USING iceberg COMMENT "Orders of the shop" ;

