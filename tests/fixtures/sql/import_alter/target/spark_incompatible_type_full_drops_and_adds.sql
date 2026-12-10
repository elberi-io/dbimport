-- spark, failed
alter table `hive`.`testdb`.`orders` alter column `customer` type string;

-- spark
alter table `hive`.`testdb`.`orders` drop column `customer` ;

-- spark
alter table `hive`.`testdb`.`orders` add columns (`customer` string) ;

