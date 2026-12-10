-- hive
alter table `testdb`.`orders` add columns ( datalake_import timestamp COMMENT "Import time from source database");

