{#
  `hgnc_id` holds one element per gene of `symbol`, in the same order, with a NULL element for a gene that has
  no HGNC id. A different length means the two arrays were built apart, and every id may sit on the wrong gene.

  A row loaded before the column existed keeps a NULL `hgnc_id` until the next re-annotation: not checked.
#}

select
    part,
    seq_id,
    task_id,
    cnv_id
from {{ source('tenant_db', 'germline__cnv__occurrence') }}
where hgnc_id is not null
  and (symbol is null or array_length(symbol) != array_length(hgnc_id))
