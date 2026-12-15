-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE dbo.orders RENAME COLUMN cust TO customer;

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE dbo.orders ADD COLUMN created timestamp without time zone;

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE dbo.orders ALTER COLUMN qty TYPE integer;

-- target schema read
dbo.orders;

-- jdbc
comment on column "dbo"."orders"."amount" is 'Order amount';

-- jdbc
comment on column "dbo"."orders"."created" is 'Created at';

