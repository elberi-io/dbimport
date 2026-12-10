-- hive
create table `testdb`.`orders_history` (`id` bigint COMMENT "Order number", `customer` varchar(50), `updated` timestamp COMMENT "Last change", datalake_iud char(1) COMMENT "SQL operation of this record was I=Insert, U=Update or D=Delete", datalake_timestamp timestamp COMMENT "Timestamp for SQL operation in Datalake") COMMENT "Orders of the shop" STORED AS ORC TBLPROPERTIES ('orc.compress'='ZLIB', 'transactional'='true', 'transactional_properties'='insert_only') ;

