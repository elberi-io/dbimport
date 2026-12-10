-- spark
alter table `hive`.`testdb`.`orders` add columns ( datalake_import timestamp COMMENT "Import time from source database" );

