CASE
  WHEN size(filter(presentWeather, w -> NOT coalesce(w.inVicinity, false))) > 0 THEN
    CASE
      WHEN exists(presentWeather, w -> NOT coalesce(w.inVicinity, false)
                  AND (w.weather IN ('rain', 'drizzle', 'hail')
                       OR (w.weather = 'thunderstorms' AND w.rawString RLIKE 'RA|DZ|GR')))
       AND exists(presentWeather, w -> NOT coalesce(w.inVicinity, false)
                  AND w.weather IN ('snow', 'snow_grains', 'snow_pellets', 'ice_pellets', 'ice_crystals'))
        THEN 'mixed'
      WHEN exists(presentWeather, w -> NOT coalesce(w.inVicinity, false)
                  AND (w.weather IN ('rain', 'drizzle', 'hail')
                       OR (w.weather = 'thunderstorms' AND w.rawString RLIKE 'RA|DZ|GR')))
        THEN 'rain'
      WHEN exists(presentWeather, w -> NOT coalesce(w.inVicinity, false)
                  AND w.weather IN ('snow', 'snow_grains', 'snow_pellets', 'ice_pellets', 'ice_crystals'))
        THEN 'snow'
      ELSE 'none'
    END
  WHEN nullif(trim(textDescription), '') IS NULL THEN NULL
  ELSE
    CASE
      WHEN regexp_replace(textDescription, '(?i)([a-z]+ )?[a-z/]+ in vicinity', '')
             RLIKE '(?i)\\b(rain|drizzle|thunderstorm|hail)|(?<!snow )\\bshowers'
       AND regexp_replace(textDescription, '(?i)([a-z]+ )?[a-z/]+ in vicinity', '')
             RLIKE '(?i)\\b(snow|ice pellets|ice crystals)'
        THEN 'mixed'
      WHEN regexp_replace(textDescription, '(?i)([a-z]+ )?[a-z/]+ in vicinity', '')
             RLIKE '(?i)\\b(rain|drizzle|thunderstorm|hail)|(?<!snow )\\bshowers'
        THEN 'rain'
      WHEN regexp_replace(textDescription, '(?i)([a-z]+ )?[a-z/]+ in vicinity', '')
             RLIKE '(?i)\\b(snow|ice pellets|ice crystals)'
        THEN 'snow'
      ELSE 'none'
    END
END
