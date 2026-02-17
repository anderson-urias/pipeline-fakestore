COPY (
    SELECT
        *
    FROM read_parquet('{dir_silver_carrinhos}')
)
TO '{dir_gold_fact_vendas}'
(FORMAT PARQUET);