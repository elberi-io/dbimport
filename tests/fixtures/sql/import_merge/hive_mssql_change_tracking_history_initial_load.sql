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
   `datalake_iud`,
   `datalake_update`
from `testdb`.`orders` 
where datalake_update = TIMESTAMP('2026-06-01 10:00:00.000000') 
;

-- hive
truncate table `etl_import_staging`.`testdb__orders__staging__pkonly__deleted`;

-- hive
insert into table `etl_import_staging`.`testdb__orders__staging__pkonly__deleted` 
(`id`) 
select T.`id` 
from `testdb`.`orders` as T 
left outer join `etl_import_staging`.`testdb__orders__staging` as S 
on 
   T.`id` = S.`id` 
where 
   S.`id` is null 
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
from `etl_import_staging`.`testdb__orders__staging__pkonly__deleted` as D 
left join `testdb`.`orders` as T 
on 
   T.`id` = D.`id` ;

-- hive
merge into `testdb`.`orders` as T 
using `etl_import_staging`.`testdb__orders__staging__pkonly__deleted` as D 
on 
   T.`id` = D.`id` 
when matched then delete 
;

