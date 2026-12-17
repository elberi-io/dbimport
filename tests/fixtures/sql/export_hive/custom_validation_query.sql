-- hive
select sum(amount) from testdb.orders where paid and (id > 1000);

-- jdbc
select sum(amount) from dbo.orders where paid;

