-- hive
alter table `testdb`.`orders_history` add columns ( dbimport_source varchar(256) );

-- hive
alter table `testdb`.`orders_history` add columns ( datalake_iud char(1) COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete");

-- hive
alter table `testdb`.`orders_history` add columns ( datalake_timestamp timestamp COMMENT "Timestamp for insert in Datalake");

