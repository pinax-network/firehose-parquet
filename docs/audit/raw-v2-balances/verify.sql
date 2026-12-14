-- Set core, evidence, network and segment in the same DuckDB session.
LOAD delta;
CREATE TEMP TABLE expected AS
SELECT block_num, native, erc20, native_sha256, erc20_sha256
FROM read_csv(getvariable('evidence'))
WHERE network = getvariable('network') AND segment = getvariable('segment');

CREATE TEMP TABLE observed AS
SELECT block_num, 'native' AS asset, '' AS contract, address, amount
FROM delta_scan(getvariable('core') || '/native_balances')
UNION ALL
SELECT block_num, 'erc20', contract_address, address, amount
FROM delta_scan(getvariable('core') || '/erc20_balances');

CREATE TEMP TABLE actual AS
WITH lines AS (
    SELECT block_num, asset, contract || ',' || address || ',' || amount || chr(10) AS line
    FROM observed
)
SELECT block_num,
       count(*) FILTER (asset = 'native') AS native,
       count(*) FILTER (asset = 'erc20') AS erc20,
       sha256(coalesce(string_agg(line, '' ORDER BY line) FILTER (asset = 'native'), '')) AS native_sha256,
       sha256(coalesce(string_agg(line, '' ORDER BY line) FILTER (asset = 'erc20'), '')) AS erc20_sha256
FROM lines
GROUP BY block_num;

CREATE TEMP TABLE missing AS FROM expected EXCEPT ALL FROM actual;
CREATE TEMP TABLE extra AS FROM actual EXCEPT ALL FROM expected;
SELECT 'missing' AS difference, * FROM missing
UNION ALL
SELECT 'extra', * FROM extra
ORDER BY block_num;
SELECT IF(
    EXISTS (FROM expected) AND NOT EXISTS (FROM missing) AND NOT EXISTS (FROM extra)
    AND NOT EXISTS (SELECT 1 FROM observed GROUP BY block_num, asset, contract, address HAVING count(*) > 1),
    'PASS', error('unexpected or missing balance rows')
) AS result;
