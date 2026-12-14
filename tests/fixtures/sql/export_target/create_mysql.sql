-- jdbc
select count(table_name) from information_schema.tables where table_schema = 'targetdb' and table_name = 'orders';

-- jdbc
create table dbo.orders (id bigint NULL comment "Order number", customer varchar(50) NULL , code char(3) NULL , amount decimal(10,2) NULL comment "Order amount", price double NULL , qty int NULL , small tinyint NULL , paid boolean NULL , created timestamp NULL comment "Created at", note text NULL );

-- jdbc
truncate table orders;

