-- spark
alter table `hive`.`testdb`.`orders` add columns ( dbimport_source string );

-- spark
alter table `hive`.`testdb`.`orders` add columns ( datalake_insert timestamp COMMENT "Timestamp for insert in Datalake" );

-- spark
alter table `hive`.`testdb`.`orders` add columns ( datalake_iud string COMMENT "Last operation of this record was I=Insert, U=Update or D=Delete");

-- spark
alter table `hive`.`testdb`.`orders` add columns ( datalake_update timestamp COMMENT "Timestamp for last update in Datalake");

-- spark
alter table `hive`.`testdb`.`orders` add columns ( datalake_delete timestamp COMMENT "Timestamp for soft delete in Datalake");

