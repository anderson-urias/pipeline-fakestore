COPY (
    SELECT
        *
    FROM read_parquet('{dir_silver_produtos}')
)
TO '{dir_gold_dim_produtos}'
(FORMAT PARQUET);