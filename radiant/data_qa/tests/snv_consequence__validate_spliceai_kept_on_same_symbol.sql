{#
  A consequence keeps the SpliceAI score its symbol alone used to give it.

  The SpliceAI join is on the gene: `hgnc_id` when a side has one, its symbol otherwise. The two sides
  resolve their `hgnc_id` on their own, so a consequence resolved through its `gene_id` no longer
  matches a SpliceAI row whose symbol has no HGNC entry, and the score is lost without an error.

  Counts the (locus, symbol) pairs SpliceAI scores, and those of them that carry no `spliceai_ds`.
  Returns one row, with the figures, when more than 0.1% are lost.

  A warning for now: the threshold is a first guess, to set from a run on real data.
#}

{{ config(severity='warn') }}

with scored as (
    select distinct locus_id, symbol
    from {{ source('radiant', 'spliceai') }}
    where spliceai_ds is not null
      and symbol is not null
),

pairs as (
    select
        c.locus_id,
        c.symbol,
        max(case when c.spliceai_ds is not null then 1 else 0 end) as kept
    from {{ source('radiant', 'snv__consequence') }} c
    join scored s
        on s.locus_id = c.locus_id
       and s.symbol = c.symbol
    group by c.locus_id, c.symbol
)

select
    count(*) as scored_pairs,
    sum(1 - kept) as lost_pairs
from pairs
having sum(1 - kept) > 0.001 * count(*)
