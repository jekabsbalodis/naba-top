MODEL (
  name sqlmesh_data.mart.top100,
  kind VIEW,
  grain (year, artist, song_name),
  audits (
    unique_combination_of_columns(columns := (year, final_place, artist, song_name)),
    not_null(columns := (year, final_place, artist, song_name))
  )
);

WITH deduplicated AS (
  SELECT
    year,
    place,
    artist,
    song_name,
    weeks_in_chart,
    raw_points,
    score,
    chart_type
  FROM (
    SELECT
      year,
      place,
      artist,
      song_name,
      weeks_in_chart,
      raw_points,
      score,
      chart_type,
      row_number()
        OVER (PARTITION BY year, artist ORDER BY place)
        AS artist_rank
    FROM sqlmesh_data.mart.all_songs_ranked
  )
  WHERE
    artist_rank = 1
),

top10_part AS (
  SELECT
    year,
    place,
    artist,
    song_name,
    weeks_in_chart,
    raw_points,
    score,
    chart_type
  FROM (
    SELECT
      year,
      place,
      artist,
      song_name,
      weeks_in_chart,
      raw_points,
      score,
      chart_type,
      row_number() OVER (PARTITION BY year ORDER BY place ASC) AS quota_rank
    FROM deduplicated
    WHERE
      chart_type = 'top10'
  )
  WHERE
    quota_rank <= @top100_top10_quota
),

remaining_songs AS (
  SELECT
    d.year,
    d.place,
    d.artist,
    d.song_name,
    d.weeks_in_chart,
    d.raw_points,
    d.score,
    d.chart_type,
    row_number() OVER (PARTITION BY d.year ORDER BY d.place ASC) AS fill_rank
  FROM deduplicated AS d
  WHERE
    NOT EXISTS (
      SELECT 1
      FROM top10_part AS t
      WHERE
        t.year = d.year
        AND t.artist = d.artist AND t.song_name = d.song_name
    )
),

combined AS (
  SELECT
    year,
    place,
    artist,
    song_name,
    weeks_in_chart,
    raw_points,
    score,
    chart_type
  FROM top10_part
  UNION ALL
  SELECT
    year,
    place,
    artist,
    song_name,
    weeks_in_chart,
    raw_points,
    score,
    chart_type
  FROM remaining_songs AS r
  WHERE
    fill_rank <= @top100_total - (
      SELECT count(*)
      FROM top10_part AS t
      WHERE r.year = t.year

    )
)

SELECT
  rank() OVER (PARTITION BY year ORDER BY place ASC) AS final_place,
  year,
  place,
  artist,
  song_name,
  weeks_in_chart,
  raw_points,
  score,
  chart_type
FROM combined
ORDER BY
  year ASC,
  final_place ASC,
  artist,
  song_name
