-- hive
alter table `etl_export_staging`.`test_target__dbo__orders__exporttemptable` change column `client` `customer` varchar(20);

-- hive
alter table `etl_export_staging`.`test_target__dbo__orders__exporttemptable` change column `customer` `customer` varchar(50);

