-- hive
alter table `testdb`.`orders` drop constraint old_pk;

-- hive
alter table `testdb`.`orders` add constraint testdb__orders__PK primary key (`id`) DISABLE NOVALIDATE;

