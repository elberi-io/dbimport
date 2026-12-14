-- spark
merge into hive.`testdb`.`orders` as T 
using hive.`etl_import_staging`.`testdb__orders__staging` as S 
on 
   T.`id` = S.`id` 
when matched and (
   T.`customer` != S.`customer` or ( T.`customer` is null and S.`customer` is not null ) or ( T.`customer` is not null and S.`customer` is null ) 
   or T.`updated` != S.`updated` or ( T.`updated` is null and S.`updated` is not null ) or ( T.`updated` is not null and S.`updated` is null ) 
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
insert into table hive.`testdb`.`orders_history` 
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
from hive.`etl_import_staging`.`testdb__orders__staging__pkonly__deleted` as D 
left join hive.`testdb`.`orders` as T 
on 
   T.`id` = D.`id` ;

-- spark
delete from hive.`testdb`.`orders` as T 
where exists ( 
   select `id` 
   from hive.`etl_import_staging`.`testdb__orders__staging__pkonly__deleted` as D 
   where 
      T.`id` = D.`id` 
   ) 
;

