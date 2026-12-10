-- hive
alter table `testdb`.`orders` change column datalake_import datalake_insert timestamp;

-- hive
alter table `testdb`.`orders` add columns ( datalake_iud char(1) COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete");

-- hive
alter table `testdb`.`orders` add columns ( datalake_update timestamp COMMENT "Timestamp for last update in Datalake");

