COPY (
    SELECT
        *
    FROM read_parquet('{dir_silver_usuarios}')
)
TO '{dir_gold_dim_usuarios}'
(FORMAT PARQUET);