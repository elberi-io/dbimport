-- hive
create table `testdb`.`orders` (`id` int COMMENT "Order number", `customer` varchar(50), `updated` timestamp COMMENT "Last change", datalake_iud char(1) COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete", datalake_insert timestamp COMMENT "Timestamp for insert in Datalake", datalake_update timestamp COMMENT "Timestamp for last update in Datalake", datalake_delete timestamp COMMENT "Timestamp for soft delete in Datalake") COMMENT "Orders of the shop" CLUSTERED BY (`id`) into 4 buckets STORED AS ORC TBLPROPERTIES ('orc.compress'='ZLIB', 'transactional'='true') ;

