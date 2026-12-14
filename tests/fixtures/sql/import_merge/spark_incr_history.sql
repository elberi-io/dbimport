-- spark
merge into hive.`testdb`.`orders` as T 
using hive.`etl_import_staging`.`testdb__orders__staging` as S 
on 
   T.`id` = S.`id` 
when matched then update set  
   `customer` = S.`customer`, 
   `updated` = S.`updated`, 
   `datalake_iud` = 'U', 
   `datalake_update` = TIMESTAMP('2026-06-01 10:00:00.000000') 
when not matched then insert (  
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

-- spark
insert into table hive.`testdb`.`orders_history` 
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
   `datalake_iud`,
   `datalake_update`
from hive.`testdb`.`orders` 
where datalake_update = TIMESTAMP('2026-06-01 10:00:00.000000') 
;

