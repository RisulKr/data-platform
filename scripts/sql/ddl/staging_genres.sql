CREATE TABLE IF NOT EXISTS stg.genres (
    id UInt32,
    name String
)
ENGINE = MergeTree()
ORDER BY id;

INSERT INTO stg.genres(id, name)
SELECT 
    toUInt32(coalesce(g.id, 0)) as id,
    coalesce(g.name, '') as name
FROM stg.v_source_genres
ARRAY JOIN genres AS g
WHERE g.id IS NOT NULL;


