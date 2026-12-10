-- hive
alter table `testdb`.`orders` add constraint testdb__orders__fk__customers__customer foreign key (`customer`) REFERENCES `testdb`.`customers` (`id`) DISABLE NOVALIDATE RELY;

