"""GDELT 2.0 file layout and parsing, shared by the history download and the live producer.

One canonical definition of the raw columns and of the subset the pipeline keeps,
so the historical archive and the live stream produce identical records.
"""

from __future__ import annotations

import io
import time
import zipfile
from datetime import datetime, timedelta

import pandas as pd
import requests

BASE_URL = "https://data.gdeltproject.org/gdeltv2/"
STREAMS = {"english": "", "translated": "translation."}


def config_streams(config: dict) -> list[str]:
    """GDELT streams the scores are built from: config key `streams`, default both.

    English only removes the translated feed's lag (often 15-60+ min) from the live path at
    the cost of non-English coverage. Every component (batch, snapshot, producer, live
    scorer) reads the same key, so live == batch still holds for either choice."""
    chosen = list(config.get("streams", list(STREAMS)))
    unknown = sorted(set(chosen) - set(STREAMS))
    if unknown or not chosen:
        raise ValueError(f"streams must be a non-empty subset of {list(STREAMS)}, got {chosen}")
    return [s for s in STREAMS if s in chosen]

EVENT_COLUMNS = [
    "GLOBALEVENTID", "SQLDATE", "MonthYear", "Year", "FractionDate",
    "Actor1Code", "Actor1Name", "Actor1CountryCode", "Actor1KnownGroupCode", "Actor1EthnicCode",
    "Actor1Religion1Code", "Actor1Religion2Code", "Actor1Type1Code", "Actor1Type2Code", "Actor1Type3Code",
    "Actor2Code", "Actor2Name", "Actor2CountryCode", "Actor2KnownGroupCode", "Actor2EthnicCode",
    "Actor2Religion1Code", "Actor2Religion2Code", "Actor2Type1Code", "Actor2Type2Code", "Actor2Type3Code",
    "IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass", "GoldsteinScale",
    "NumMentions", "NumSources", "NumArticles", "AvgTone",
    "Actor1Geo_Type", "Actor1Geo_FullName", "Actor1Geo_CountryCode", "Actor1Geo_ADM1Code", "Actor1Geo_ADM2Code",
    "Actor1Geo_Lat", "Actor1Geo_Long", "Actor1Geo_FeatureID",
    "Actor2Geo_Type", "Actor2Geo_FullName", "Actor2Geo_CountryCode", "Actor2Geo_ADM1Code", "Actor2Geo_ADM2Code",
    "Actor2Geo_Lat", "Actor2Geo_Long", "Actor2Geo_FeatureID",
    "ActionGeo_Type", "ActionGeo_FullName", "ActionGeo_CountryCode", "ActionGeo_ADM1Code", "ActionGeo_ADM2Code",
    "ActionGeo_Lat", "ActionGeo_Long", "ActionGeo_FeatureID",
    "DATEADDED", "SOURCEURL",
]
EVENT_KEEP = [
    "GLOBALEVENTID", "SQLDATE", "Actor1Code", "Actor1Name", "Actor2Code", "Actor2Name",
    "IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass", "GoldsteinScale",
    "NumMentions", "NumSources", "NumArticles", "AvgTone",
    "ActionGeo_Type", "ActionGeo_FullName", "ActionGeo_CountryCode", "ActionGeo_ADM1Code",
    "ActionGeo_Lat", "ActionGeo_Long", "ActionGeo_FeatureID", "DATEADDED", "SOURCEURL",
]
MENTION_COLUMNS = [
    "GLOBALEVENTID", "EventTimeDate", "MentionTimeDate", "MentionType", "MentionSourceName",
    "MentionIdentifier", "SentenceID", "Actor1CharOffset", "Actor2CharOffset", "ActionCharOffset",
    "InRawText", "Confidence", "MentionDocLen", "MentionDocTone", "MentionDocTranslationInfo", "Extras",
]
MENTION_KEEP = [
    "GLOBALEVENTID", "EventTimeDate", "MentionTimeDate", "MentionType", "MentionSourceName",
    "MentionIdentifier", "Confidence", "MentionDocTone",
]

LASTUPDATE_URLS = {"english": BASE_URL + "lastupdate.txt", "translated": BASE_URL + "lastupdate-translation.txt"}
STAMP_FORMAT = "%Y%m%d%H%M%S"


def stamp_after(stamp: str, n: int = 1) -> str:
    return (datetime.strptime(stamp, STAMP_FORMAT) + timedelta(minutes=15 * n)).strftime(STAMP_FORMAT)


def latest_stamp(session: requests.Session, stream: str = "english") -> str:
    """Timestamp of the newest published batch, from GDELT's lastupdate file."""
    text = session.get(LASTUPDATE_URLS[stream], timeout=30).text
    return text.split()[2].rsplit("/", 1)[1].split(".")[0]


def fetch_table(session: requests.Session, stamp: str, prefix: str, table: str,
                columns: list[str]) -> pd.DataFrame | None:
    """Download one 15-minute zip and parse it. Returns None when the file does not exist."""
    url = f"{BASE_URL}{stamp}.{prefix}{table}.CSV.zip"
    for attempt in range(4):
        try:
            response = session.get(url, timeout=60)
            if response.status_code == 404:
                return None
            response.raise_for_status()
            with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
                raw = archive.read(archive.namelist()[0])
            if not raw.strip():
                return pd.DataFrame(columns=columns)  # GDELT occasionally publishes an empty batch
            frame = pd.read_csv(
                io.BytesIO(raw), sep="\t", header=None, dtype=str, quoting=3,
                na_filter=False, encoding="utf-8", encoding_errors="replace",
                on_bad_lines="skip", engine="c",
            )
            if frame.shape[1] != len(columns):
                frame = frame.iloc[:, : len(columns)]
                if frame.shape[1] != len(columns):
                    raise ValueError(f"{url}: {frame.shape[1]} columns")
            frame.columns = columns
            return frame
        except (requests.RequestException, zipfile.BadZipFile) as error:
            if attempt == 3:
                raise RuntimeError(f"{url}: {error}") from error
            time.sleep(2 * (attempt + 1))
    return None
