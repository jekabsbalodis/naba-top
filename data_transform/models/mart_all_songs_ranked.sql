MODEL (
  name sqlmesh_data.mart.all_songs_ranked,
  kind VIEW,
  grain (artist, song_name, year),
  audits (
    unique_combination_of_columns(columns := (artist, song_name, year)),
    not_null(columns := (place,year,artist,song_name,weeks_in_chart,raw_points, score,chart_type))
  )
);

WITH song_scores AS (
  SELECT
    year(c.week) AS year,
    c.artist,
    c.song_name,
    count(*) AS weeks_in_chart,
    round(
      fsum(
        CASE
          WHEN c.chart_type = 'top10' AND NOT c.place IS NULL
            THEN (
              11 - c.place
            )
          WHEN c.chart_type = 'top25'
            THEN (
              (
                26 - c.place
              ) / 2.5
            )
          ELSE 0
        END
      ),
      4
    ) AS normalized_points,
    round(
      fsum(
        CASE
          WHEN c.chart_type = 'top10' AND NOT c.place IS NULL
            THEN (
              11 - c.place
            )
          WHEN c.chart_type = 'top25'
            THEN (
              26 - c.place
            )
          ELSE 0
        END
      ),
      4
    ) AS raw_points,
    CASE
      WHEN bool_or(cast(c.chart_type = 'top10' AS BOOLEAN))
        THEN 'top10'
      ELSE 'top25'
    END AS chart_type
  FROM sqlmesh_data.fct.charts AS c
  WHERE
    NOT c.place IS NULL
  GROUP BY
    year(c.week),
    c.artist,
    c.song_name
)

SELECT
  rank()
    OVER (
      PARTITION BY year
      ORDER BY
        ss.normalized_points DESC, ss.weeks_in_chart ASC, ss.raw_points DESC
    )
    AS place,
  year,
  ss.artist,
  ss.song_name,
  ss.weeks_in_chart,
  ss.raw_points,
  ss.normalized_points AS score,
  ss.chart_type
FROM song_scores AS ss
ORDER BY
  year ASC,
  place ASC,
  artist ASC,
  song_name ASC
