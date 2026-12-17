-- hive
alter table `etl_export_staging`.`test_target__dbo__orders__exporttemptable` change column `quantity` `qty` int;

-- hive
alter table `etl_export_staging`.`test_target__dbo__orders__exporttemptable` add columns (`created` timestamp);

-- hive
alter table `etl_export_staging`.`test_target__dbo__orders__exporttemptable` change column `id` `id` bigint;

-- hive
alter table `etl_export_staging`.`test_target__dbo__orders__exporttemptable` change column `amount` `amount` decimal(10,2) comment "Order amount";

-- hive
alter table `etl_export_staging`.`test_target__dbo__orders__exporttemptable` change column `created` `created` timestamp comment "Created at";

