-- target schema read
DBO.ORDERS;

-- jdbc
ALTER TABLE "DBO"."ORDERS" RENAME COLUMN "CUST" TO "CUSTOMER";

-- target schema read
DBO.ORDERS;

-- jdbc
ALTER TABLE "DBO"."ORDERS" ADD "CREATED" DATE;

-- target schema read
DBO.ORDERS;

-- jdbc
ALTER TABLE "DBO"."ORDERS" MODIFY ("QTY" NUMBER);

-- target schema read
DBO.ORDERS;

-- jdbc
comment on column "DBO"."ORDERS"."AMOUNT" is 'Order amount';

-- jdbc
comment on column "DBO"."ORDERS"."CREATED" is 'Created at';

