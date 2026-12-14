-- jdbc
select count(table_name) from information_schema.tables where table_catalog = 'targetdb' and table_schema = 'dbo' and table_name = 'orders';

-- jdbc
create table "dbo"."orders" ("id" bigint NULL comment 'Order number', "customer" TEXT(50) NULL , "code" TEXT(3) NULL , "amount" decimal(10,2) NULL comment 'Order amount', "price" double NULL , "qty" int NULL , "small" tinyint NULL , "paid" boolean NULL , "created" TIMESTAMP_NTZ NULL comment 'Created at', "note" string NULL );

-- jdbc
truncate table "dbo"."orders";

