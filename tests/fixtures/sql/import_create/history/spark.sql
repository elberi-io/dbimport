-- spark
create table hive.`testdb`.`orders_history` (`id` int COMMENT "Order number", `customer` varchar(50), `updated` timestamp COMMENT "Last change", datalake_iud char(1) COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete", datalake_timestamp timestamp COMMENT "Timestamp for SQL operation in Datalake") USING iceberg COMMENT "Orders of the shop" ;

