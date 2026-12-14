-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE orders CHANGE COLUMN cust customer varchar(50);

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE orders ADD COLUMN created timestamp NULL;

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE orders CHANGE COLUMN qty qty int NULL;

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE orders CHANGE COLUMN amount amount decimal(10,2) NULL COMMENT 'Order amount';

-- jdbc
ALTER TABLE orders CHANGE COLUMN created created timestamp NULL COMMENT 'Created at';

