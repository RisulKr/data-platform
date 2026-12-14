				
CREATE TABLE IF NOT EXISTS stg.movies (
    id UInt64,
    genre_id ARRAY(UInt64),
    title String,
    original_language String,
    overview String,
    release_date DATE,
    popularity Float64,
    vote_average Float64,
    vote_count String,
    softcore Float64,
    adult boolean
)


INSERT INTO stg.movies
(
    id, genre_id, title, original_language, overview,
    release_date, popularity, vote_average, vote_count, softcore, adult
)
SELECT
    toUInt64(coalesce(r.id, 0)),
    arrayMap(x -> toUInt64(coalesce(x, 0)), r.genre_ids),
    coalesce(r.title, ''),
    coalesce(r.original_language, ''),
    coalesce(r.overview, ''),
    coalesce(toDateOrNull(nullIf(r.release_date, '')), toDate('1970-01-01')),
    coalesce(r.popularity, 0.0),
    coalesce(r.vote_average, 0.0),
    toString(coalesce(r.vote_count, 0)),
    toFloat64(coalesce(r.softcore, false)),
    coalesce(r.adult, false)
FROM stg.v_movies
ARRAY JOIN results AS r
WHERE r.id IS NOT NULL;