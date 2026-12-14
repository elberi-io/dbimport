-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE "dbo"."orders" RENAME COLUMN "cust" TO "customer";

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE "dbo"."orders" ADD COLUMN "created" TIMESTAMP_NTZ;

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE "dbo"."orders" ALTER COLUMN "qty" TYPE int;

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE "dbo"."orders" ALTER COLUMN "amount" COMMENT 'Order amount';

-- jdbc
ALTER TABLE "dbo"."orders" ALTER COLUMN "created" COMMENT 'Created at';

