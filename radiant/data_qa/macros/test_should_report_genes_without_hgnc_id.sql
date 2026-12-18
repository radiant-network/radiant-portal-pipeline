{#
  Generic test, report only: the genes of a table that have no `hgnc_id`, one row per gene with its row count.
  Always a warning, never a failure: a gene with no HGNC entry, or whose id or symbol names several genes,
  legitimately stays null. The count is there to be followed from one HGNC release to the next: a jump means
  the lookup or a source changed shape.

  `gene_column`: the column that names the gene in this table (`symbol`, `gene_id`).

  Passes without looking when the table has no `hgnc_id` column yet (migration not run).

  Usage in a sources.yml:

    tables:
      - name: omim_gene_panel
        tests:
          - should_report_genes_without_hgnc_id:
              name: omim_gene_panel__report_genes_without_hgnc_id
              gene_column: symbol
#}

{% test should_report_genes_without_hgnc_id(model, gene_column) %}

    {{ config(severity='warn') }}

    {%- set columns = adapter.get_columns_in_relation(model) | map(attribute='name') | map('lower') | list -%}

    {%- if 'hgnc_id' not in columns -%}
        select 1 as dummy where 1 = 0
    {%- else -%}
        select
            {{ adapter.quote(gene_column) }} as gene,
            count(*) as n_rows
        from {{ model }}
        where hgnc_id is null
          and {{ adapter.quote(gene_column) }} is not null
        group by {{ adapter.quote(gene_column) }}
    {%- endif -%}

{% endtest %}
