-- hive
merge into `testdb`.`orders` as T 
using `etl_import_staging`.`testdb__orders__staging` as S 
on 
   T.`id` = S.`id` 
when matched and ( S.datalake_mssql_changetrack_operation is null or S.datalake_mssql_changetrack_operation != 'D' ) 
then update set  
   `customer` = S.`customer`, 
   `updated` = S.`updated`, 
   `datalake_iud` = 'U', 
   `datalake_update` = TIMESTAMP('2026-06-01 10:00:00.000000') 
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

-- hive
insert into table `testdb`.`orders_history` 
(  
   `customer`, 
   `id`, 
   `updated`,
   `datalake_iud`,
   `datalake_timestamp`
) 
select  
   `customer`, 
   `id`, 
   `updated`,
   `datalake_mssql_changetrack_operation` as `datalake_iud`,
   timestamp('2026-06-01 10:00:00.000000') as `datalake_timestamp`
from `etl_import_staging`.`testdb__orders__staging` 
where datalake_mssql_changetrack_operation != 'D' 
;

-- hive
insert into table `testdb`.`orders_history` 
(  
   `customer`, 
   `id`, 
   `updated`,
   `datalake_iud`,
   `datalake_timestamp`
) 
select  
   T.`customer`, 
   T.`id`, 
   T.`updated`,
   'D' as `datalake_iud`,
   timestamp('2026-06-01 10:00:00.000000') as `datalake_timestamp`
from `etl_import_staging`.`testdb__orders__staging` as D 
inner join `testdb`.`orders` as T 
on 
   T.`id` = D.`id` 
where D.datalake_mssql_changetrack_operation == 'D' 
;

-- hive
merge into `testdb`.`orders` as T 
using `etl_import_staging`.`testdb__orders__staging` as D 
on 
   T.`id` = D.`id` 
and D.datalake_mssql_changetrack_operation == 'D' 
when matched then delete 
;

