-- jdbc
select count(table_name) from INFORMATION_SCHEMA.COLUMNS where table_schema = 'dbo' and table_name = 'orders';

-- jdbc
create table dbo.orders (id bigint NULL , customer varchar(50) NULL , code char(3) NULL , amount decimal(10,2) NULL , price real NULL , qty int NULL , small tinyint NULL , paid tinyint NULL , created datetime NULL , note varchar(max) NULL );

-- jdbc
truncate table dbo.orders;

