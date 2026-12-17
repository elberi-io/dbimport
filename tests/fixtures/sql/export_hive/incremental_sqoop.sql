-- hive
select max(`created`) from `testdb`.`orders`;

-- hive
insert into `etl_export_staging`.`test_target__dbo__orders__exporttemptable` (`id`, `customer`, `code`, `amount`, `price`, `qty`, `small`, `paid`, `created`, `note`) select `id`, `customer`, `code`, `amount`, `price`, `quantity`, `small`, `paid`, `created`, `note` from `testdb`.`orders` where `created` > "2026-05-01 00:00:00" and `created` <= "2026-06-01 10:00:00" ;

-- hive
select count(1) as rowcount from `testdb`.`orders` where `created` > "2026-05-01 00:00:00" and `created` <= "2026-06-01 10:00:00" ;

-- jdbc
select count(1) from orders where created > STR_TO_DATE('2026-05-01 00:00:00', '%Y-%m-%d %H:%i:%s') and created <= STR_TO_DATE('2026-06-01 10:00:00', '%Y-%m-%d %H:%i:%s') ;

