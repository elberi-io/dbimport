-- hive
alter table `testdb`.`orders` add columns ( dbimport_source varchar(256) );

-- hive
alter table `testdb`.`orders` add columns ( datalake_insert timestamp COMMENT "Timestamp for insert in Datalake");

-- hive
alter table `testdb`.`orders` add columns ( datalake_iud char(1) COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete");

-- hive
alter table `testdb`.`orders` add columns ( datalake_update timestamp COMMENT "Timestamp for last update in Datalake");

-- hive
alter table `testdb`.`orders` add columns ( datalake_delete timestamp COMMENT "Timestamp for soft delete in Datalake");

