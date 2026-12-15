-- jdbc
select count(owner) from all_tables where owner = 'DBO' and table_name = 'ORDERS';

-- jdbc
create table "DBO"."ORDERS" ("ID" number(19) NULL , "CUSTOMER" varchar2(50) NULL , "CODE" char(3) NULL , "AMOUNT" number(10,2) NULL , "PRICE" binary_double NULL , "QTY" number NULL , "SMALL" number(3) NULL , "PAID" number(1) NULL , "CREATED" date NULL , "NOTE" clob NULL );

-- jdbc
truncate table "DBO"."ORDERS";

