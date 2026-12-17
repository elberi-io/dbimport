-- hive
select max(`created`) from `testdb`.`orders`;

-- hive
select count(1) as rowcount from `testdb`.`orders` where `created` <= "2026-06-01 10:00:00"  and (paid or price > 0);

-- jdbc
select count(1) from orders;

