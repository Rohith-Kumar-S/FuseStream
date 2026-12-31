"""The precipitation mapping (plan, output table section), written as an Expression rule.
Every case goes through the same allowed list check as the UI."""

import os

import pytest

from expression_rule import apply_expression, check_expression

PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "expressions", "precipitation.sql")
SCHEMA = (
    "case string, presentWeather array<struct<intensity: string, modifier: string, weather: string,"
    " rawString: string, inVicinity: boolean>>, textDescription string"
)


def item(weather, raw="", modifier=None, vicinity=False):
    return (None, modifier, weather, raw, vicinity)


# (case, presentWeather, textDescription, expected)
CASES = [
    # presentWeather decides when it has items at the station
    ("rain", [item("rain", "-RA")], "Light Rain", "rain"),
    ("drizzle", [item("drizzle", "DZ")], None, "rain"),
    ("freezing rain", [item("rain", "FZRA", "freezing")], None, "rain"),
    ("freezing drizzle", [item("drizzle", "FZDZ", "freezing")], None, "rain"),
    ("thunderstorm with rain", [item("thunderstorms", "TSRA")], None, "rain"),
    ("hail", [item("hail", "GR")], None, "rain"),
    ("snow", [item("snow", "SN")], None, "snow"),
    ("snow showers", [item("snow", "-SHSN", "showers")], "Light Rain", "snow"),  # list wins over text
    ("snow grains", [item("snow_grains", "SG")], None, "snow"),
    ("snow pellets", [item("snow_pellets", "GS")], None, "snow"),
    ("ice pellets", [item("ice_pellets", "PL")], None, "snow"),
    ("ice crystals", [item("ice_crystals", "IC")], None, "snow"),
    ("rain and snow", [item("rain", "RA"), item("snow", "SN")], None, "mixed"),
    ("fog", [item("fog_mist", "BR")], "Fog/Mist", "none"),
    ("thunderstorm without rain", [item("thunderstorms", "TS")], None, "none"),
    # vicinity items are dropped
    ("rain in vicinity only, text Cloudy", [item("rain", "VCSH", "showers", True)], "Cloudy", "none"),
    ("snow at station, rain in vicinity", [item("snow", "SN"), item("rain", "VCSH", "showers", True)], None, "snow"),
    ("vicinity only, no text", [item("rain", "VCSH", "showers", True)], None, None),
    # null or empty list: textDescription decides
    ("empty list, Light Rain", [], "Light Rain", "rain"),
    ("null list, Light Rain", None, "Light Rain", "rain"),
    ("empty list, Drizzle", [], "Drizzle", "rain"),
    ("empty list, Showers", [], "Showers", "rain"),
    ("empty list, Rain Showers", [], "Rain Showers", "rain"),
    ("empty list, Thunderstorm", [], "Thunderstorm", "rain"),
    ("empty list, Hail", [], "Hail", "rain"),
    ("empty list, Snow", [], "Light Snow", "snow"),
    ("empty list, Snow Showers", [], "Snow Showers", "snow"),
    ("empty list, Snow Grains", [], "Snow Grains", "snow"),          # "Grains" contains "rain"
    ("empty list, Light Snow Grains", [], "Light Snow Grains and Fog", "snow"),
    ("empty list, Freezing Rain", [], "Freezing Rain", "rain"),
    ("empty list, Snow Pellets", [], "Snow Pellets", "snow"),
    ("empty list, Ice Pellets", [], "Ice Pellets", "snow"),
    ("empty list, Ice Crystals", [], "Ice Crystals", "snow"),
    ("empty list, Rain and Snow", [], "Rain and Snow", "mixed"),
    ("empty list, Cloudy", [], "Cloudy", "none"),
    ("empty list, Fog", [], "Fog", "none"),
    ("empty list, Clear", [], "Clear", "none"),
    ("text in vicinity only", [], "Showers in Vicinity", "none"),
    ("text rain plus vicinity", [], "Light Rain and Showers in Vicinity", "rain"),
    ("text snow plus thunderstorm in vicinity", [], "Snow and Thunderstorm in Vicinity", "snow"),
    # both missing: empty
    ("empty list, empty text", [], "", None),
    ("empty list, blank text", [], "  ", None),
    ("null list, null text", None, None, None),
]


@pytest.fixture(scope="module")
def expression():
    with open(PATH, encoding="utf-8") as f:
        return f.read()


@pytest.fixture(scope="module")
def result(spark, expression):
    df = spark.createDataFrame([(c, pw, t) for c, pw, t, _ in CASES], SCHEMA)
    out = apply_expression(spark, df, "precipitation", expression)
    return {r["case"]: r["precipitation"] for r in out.collect()}


@pytest.mark.parametrize("case, expected", [(c, e) for c, _, _, e in CASES])
def test_precipitation(result, case, expected):
    assert result[case] == expected


def test_empty_list_with_light_rain_is_rain(result):
    # the case asked for explicitly: presentWeather is [] and textDescription is "Light Rain"
    assert result["empty list, Light Rain"] == "rain"


def test_expression_passes_the_allowed_list(spark, expression):
    df = spark.createDataFrame([], SCHEMA)
    assert check_expression(spark, df, expression) == [
        "coalesce", "exists", "filter", "nullif", "regexp_replace", "size", "trim",
    ]
