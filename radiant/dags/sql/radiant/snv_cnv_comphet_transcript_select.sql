-- The MANE Select and MANE Plus Clinical transcripts.
SELECT gene_id, transcript_id, chromosome, `start`, `end`, strand
FROM {{ mapping.starrocks_ensembl_mane_transcript }}
