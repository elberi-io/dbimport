-- target schema read
dbo.orders;

-- jdbc
EXEC sp_rename 'dbo.orders.cust', 'customer', 'COLUMN';

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE dbo.orders ADD created datetime NULL;

-- target schema read
dbo.orders;

-- jdbc
ALTER TABLE dbo.orders ALTER COLUMN qty int NULL;

-- target schema read
dbo.orders;

-- jdbc
IF NOT EXISTS (SELECT NULL FROM SYS.EXTENDED_PROPERTIES WHERE [major_id] = OBJECT_ID('orders')   AND [name] = N'MS_Description'    AND [minor_id] = (      SELECT [column_id] FROM SYS.COLUMNS       WHERE [name] = 'amount'          AND [object_id] = OBJECT_ID('orders')      )   )EXEC sys.sp_addextendedproperty @name=N'MS_Description', @value=N'Order amount' , @level0type=N'SCHEMA',@level0name=N'dbo', @level1type=N'TABLE',@level1name=N'orders', @level2type=N'COLUMN',@level2name=N'amount' ELSE EXEC sys.sp_updateextendedproperty  @name=N'MS_Description', @value=N'Order amount' , @level0type=N'SCHEMA',@level0name=N'dbo', @level1type=N'TABLE',@level1name=N'orders', @level2type=N'COLUMN',@level2name=N'amount' ;

-- jdbc
IF NOT EXISTS (SELECT NULL FROM SYS.EXTENDED_PROPERTIES WHERE [major_id] = OBJECT_ID('orders')   AND [name] = N'MS_Description'    AND [minor_id] = (      SELECT [column_id] FROM SYS.COLUMNS       WHERE [name] = 'created'          AND [object_id] = OBJECT_ID('orders')      )   )EXEC sys.sp_addextendedproperty @name=N'MS_Description', @value=N'Created at' , @level0type=N'SCHEMA',@level0name=N'dbo', @level1type=N'TABLE',@level1name=N'orders', @level2type=N'COLUMN',@level2name=N'created' ELSE EXEC sys.sp_updateextendedproperty  @name=N'MS_Description', @value=N'Created at' , @level0type=N'SCHEMA',@level0name=N'dbo', @level1type=N'TABLE',@level1name=N'orders', @level2type=N'COLUMN',@level2name=N'created' ;

-- jdbc
IF NOT EXISTS (SELECT NULL FROM SYS.EXTENDED_PROPERTIES WHERE [major_id] = OBJECT_ID('orders')   AND [name] = N'MS_Description'    AND [minor_id] = (      SELECT [column_id] FROM SYS.COLUMNS       WHERE [name] = 'note'          AND [object_id] = OBJECT_ID('orders')      )   )EXEC sys.sp_addextendedproperty @name=N'MS_Description', @value=N'' , @level0type=N'SCHEMA',@level0name=N'dbo', @level1type=N'TABLE',@level1name=N'orders', @level2type=N'COLUMN',@level2name=N'note' ELSE EXEC sys.sp_updateextendedproperty  @name=N'MS_Description', @value=N'' , @level0type=N'SCHEMA',@level0name=N'dbo', @level1type=N'TABLE',@level1name=N'orders', @level2type=N'COLUMN',@level2name=N'note' ;

