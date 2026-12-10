-- spark
alter table `hive`.`testdb`.`orders` rename column datalake_import to datalake_insert;

-- spark
alter table `hive`.`testdb`.`orders` add columns ( datalake_iud string COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete");

-- spark
alter table `hive`.`testdb`.`orders` add columns ( datalake_update timestamp COMMENT "Timestamp for last update in Datalake");

