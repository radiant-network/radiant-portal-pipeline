{#
  Both sides of a SNV x CNV pair (RAD-605) must be occurrences of the same
  sequencing: the SNV in the germline SNV occurrences of its task, the CNV in
  the germline CNV occurrences of its task. The pairs are rebuilt whole from
  these tables at each import, so a missing side means a pair table out of
  sync with the occurrences (a failed rebuild after a re-import or a deletion).
#}

{{ config(tags=['tenant_health']) }}

select
    c.part,
    c.seq_id,
    c.snv_task_id,
    c.locus_id,
    c.cnv_task_id,
    c.cnv_id
from {{ source('tenant_db', 'germline__snv_cnv__comphet') }} c
left join {{ source('tenant_db', 'germline__snv__occurrence') }} s
    on s.part = c.part
   and s.seq_id = c.seq_id
   and s.task_id = c.snv_task_id
   and s.locus_id = c.locus_id
left join {{ source('tenant_db', 'germline__cnv__occurrence') }} v
    on v.seq_id = c.seq_id
   and v.task_id = c.cnv_task_id
   and v.cnv_id = c.cnv_id
where s.locus_id is null or v.cnv_id is null
