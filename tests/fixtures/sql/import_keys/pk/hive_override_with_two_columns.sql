-- hive
alter table `testdb`.`orders` drop constraint pk;

-- hive
alter table `testdb`.`orders` add constraint testdb__orders__PK primary key (`id`, `customer`) DISABLE NOVALIDATE;

