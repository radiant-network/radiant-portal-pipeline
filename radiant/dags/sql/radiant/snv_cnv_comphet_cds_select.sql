-- The CDS segments of the MANE transcripts. Two transcripts of a gene often share a segment.
SELECT DISTINCT gene_id, chromosome, `start`, `end`
FROM {{ mapping.starrocks_ensembl_cds }}
