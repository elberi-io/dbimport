-- hive
merge into `testdb`.`orders` as T 
using `etl_import_staging`.`testdb__orders__staging` as S 
on 
   T.`id` = S.`id` 
when matched and (
   T.`customer` != S.`customer` or ( T.`customer` is null and S.`customer` is not null ) or ( T.`customer` is not null and S.`customer` is null ) 
   or T.`updated` != S.`updated` or ( T.`updated` is null and S.`updated` is not null ) or ( T.`updated` is not null and S.`updated` is null ) 
) 
and ( S.datalake_mssql_changetrack_operation is null or S.datalake_mssql_changetrack_operation != 'D' ) 
then update set  
   `customer` = S.`customer`, 
   `updated` = S.`updated`, 
   `datalake_iud` = 'U', 
   `datalake_update` = TIMESTAMP('2026-06-01 10:00:00.000000') 
when matched and S.datalake_mssql_changetrack_operation = 'D' then delete 
when not matched and ( S.datalake_mssql_changetrack_operation is null or S.datalake_mssql_changetrack_operation != 'D' ) 
then insert (  
   `id`, 
   `customer`, 
   `updated`, 
   `datalake_iud`, 
   `datalake_insert`, 
   `datalake_update` 
) values ( 
   S.`id`, 
   S.`customer`, 
   S.`updated`, 
   'I', 
   TIMESTAMP('2026-06-01 10:00:00.000000'), 
   TIMESTAMP('2026-06-01 10:00:00.000000') 
) 
;

