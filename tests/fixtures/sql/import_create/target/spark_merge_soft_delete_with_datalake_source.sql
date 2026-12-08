-- spark
create table hive.`testdb`.`orders` (`id` int COMMENT "Order number", `customer` varchar(50), `updated` timestamp COMMENT "Last change", dbimport_source varchar(256), datalake_iud char(1) COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete", datalake_insert timestamp COMMENT "Timestamp for insert in Datalake", datalake_update timestamp COMMENT "Timestamp for last update in Datalake", datalake_delete timestamp COMMENT "Timestamp for soft delete in Datalake") USING iceberg COMMENT "Orders of the shop" ;

