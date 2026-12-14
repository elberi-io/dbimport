-- spark
merge into hive.`testdb`.`orders` as T 
using hive.`etl_import_staging`.`testdb__orders__staging` as S 
on 
   T.`id` = S.`id` 
when matched and (
   T.`customer` != S.`customer` or ( T.`customer` is null and S.`customer` is not null ) or ( T.`customer` is not null and S.`customer` is null ) 
   or T.`updated` != S.`updated` or ( T.`updated` is null and S.`updated` is not null ) or ( T.`updated` is not null and S.`updated` is null ) 
   or T.datalake_iud = 'D' 
) 
then update set  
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
   `datalake_update`, 
   `datalake_delete` 
) values ( 
   S.`id`, 
   S.`customer`, 
   S.`updated`, 
   'I', 
   TIMESTAMP('2026-06-01 10:00:00.000000'), 
   TIMESTAMP('2026-06-01 10:00:00.000000'), 
   NULL 
) 
;

-- spark
update hive.`testdb`.`orders` set    datalake_iud = 'I',    datalake_insert = datalake_update,    datalake_delete = null where    datalake_iud = 'U' and    datalake_delete is not null 
;

-- spark
truncate table hive.`etl_import_staging`.`testdb__orders__staging__pkonly__deleted`;

-- spark
insert into table hive.`etl_import_staging`.`testdb__orders__staging__pkonly__deleted` 
(`id`) 
select T.`id` 
from hive.`testdb`.`orders` as T 
left outer join hive.`etl_import_staging`.`testdb__orders__staging` as S 
on 
   T.`id` = S.`id` 
where 
   S.`id` is null 
;

-- spark
merge into hive.`testdb`.`orders` as T 
using hive.`etl_import_staging`.`testdb__orders__staging__pkonly__deleted` as D 
on 
   T.`id` = D.`id` and
   T.`datalake_delete` != 'D' 
when matched then update set 
datalake_iud  = 'D', 
datalake_update = timestamp('2026-06-01 10:00:00.000000'), 
datalake_delete = timestamp('2026-06-01 10:00:00.000000') ;

