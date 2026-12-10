-- spark
alter table `hive`.`testdb`.`orders_history` add columns ( dbimport_source string );

-- spark
alter table `hive`.`testdb`.`orders_history` add columns ( datalake_iud string COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete");

-- spark
alter table `hive`.`testdb`.`orders_history` add columns ( datalake_timestamp timestamp COMMENT "Timestamp for insert in Datalake" );

