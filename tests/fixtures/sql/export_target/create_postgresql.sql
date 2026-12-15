-- jdbc
select count(table_name) from information_schema.tables where table_catalog = 'targetdb' and table_schema = 'dbo' and table_name = 'orders';

-- jdbc
create table dbo.orders (id bigint NULL , customer character varying(50) NULL , code character(3) NULL , amount numeric(10,2) NULL , price double NULL , qty integer NULL , small integer NULL , paid boolean NULL , created timestamp without time zone NULL , note text NULL );

-- jdbc
truncate table dbo.orders;

