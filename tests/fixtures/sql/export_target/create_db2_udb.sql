-- jdbc
select count(name) from SYSIBM.SYSTABLES where upper(creator) = 'DBO' and upper(name) = 'ORDERS';

-- jdbc
create table "DBO"."ORDERS" ("ID" bigint NULL comment "Order number", "CUSTOMER" varchar(50) NULL , "CODE" char(3) NULL , "AMOUNT" decimal(10,2) NULL comment "Order amount", "PRICE" double NULL , "QTY" int NULL , "SMALL" tinyint NULL , "PAID" boolean NULL , "CREATED" timestmp NULL comment "Created at", "NOTE" clob NULL );

-- jdbc
truncate table "DBO"."ORDERS" immediate;

