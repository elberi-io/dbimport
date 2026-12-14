-- hive
merge into `testdb`.`orders` as T 
using `etl_import_staging`.`testdb__orders__staging` as S 
on 
   T.`id` = S.`id` 
when matched and ( S.datalake_flashback_operation is null or S.datalake_flashback_operation != 'D' ) 
then update set  
   `customer` = S.`customer`, 
   `updated` = S.`updated`, 
   `datalake_iud` = 'U', 
   `datalake_update` = TIMESTAMP('2026-06-01 10:00:00.000000') 
when matched and S.datalake_flashback_operation = 'D' then delete 
when not matched and ( S.datalake_flashback_operation is null or S.datalake_flashback_operation != 'D' ) 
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
   `datalake_flashback_operation` as `datalake_iud`,
   timestamp('2026-06-01 10:00:00.000000') as `datalake_timestamp`
from `etl_import_staging`.`testdb__orders__staging` 
;

