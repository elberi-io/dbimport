-- hive
create table `etl_export_staging`.`test_target__dbo__orders__exporttemptable` (`id` bigint COMMENT "Order number", `customer` varchar(50), `code` char(3), `amount` decimal(10,2) COMMENT "Order amount", `price` double, `qty` int, `small` tinyint, `paid` boolean, `created` timestamp COMMENT "Created at", `note` string) STORED AS ORC TBLPROPERTIES ('orc.compress'='ZLIB');

