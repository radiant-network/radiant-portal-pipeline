{#
  Each row is a repeat in one of the 10 kb bins it touches:
    - start must not exceed end;
    - bin must lie between the bins of start and end.
#}

select
    chromosome,
    bin,
    start,
    `end`
from {{ source('radiant', 'ucsc_simple_repeat') }}
where start > `end`
   or bin < start DIV 10000
   or bin > `end` DIV 10000
