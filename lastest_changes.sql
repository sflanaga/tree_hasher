WITH LatestRuns AS (
    -- 1. Identify the two latest Run IDs
    SELECT 
        id
    FROM 
        run_meta
    ORDER BY 
        start_time DESC
    LIMIT 2
),
RunA AS (
    -- 2. Select files from the OLDEST of the two latest runs (Run A)
    SELECT 
        id
    FROM 
        LatestRuns
    ORDER BY 
        id ASC  -- The run with the smaller ID is the older one
    LIMIT 1
),
RunB AS (
    -- 3. Select files from the NEWEST of the two latest runs (Run B)
    SELECT 
        id
    FROM 
        LatestRuns
    ORDER BY 
        id DESC -- The run with the larger ID is the newer one
    LIMIT 1
)
SELECT
    f_a.path,
    f_a.sha1 AS sha1_older_run,
    f_b.sha1 AS sha1_newer_run,
    f_a.size_bytes AS size_older_run,
    f_b.size_bytes AS size_newer_run
FROM 
    files AS f_a
INNER JOIN
    files AS f_b ON f_a.path = f_b.path -- Match files by path
WHERE
    -- Filter Run A (Older)
    f_a.run_id = (SELECT id FROM RunA) 
    
    -- Filter Run B (Newer)
    AND f_b.run_id = (SELECT id FROM RunB)
    
    -- Filter where the content hash is different
    AND f_a.sha1 <> f_b.sha1
ORDER BY
    f_a.path;

