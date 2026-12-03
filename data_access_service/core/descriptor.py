from decimal import Decimal
from dataclasses import dataclass
from enum import Enum
from typing import Final, Optional


@dataclass
class Depth:
    min: Final[Decimal]
    max: Final[Decimal]
    unit: Final[str]


@dataclass
class Coordinate:
    min: Final[Decimal]
    max: Final[Decimal]


@dataclass
class TimeRange:
    """Earliest and latest day, as ``YYYYMMDD`` numbers in UTC."""

    min_date: Final[int]
    max_date: Final[int]


class KeyType(str, Enum):
    """The kind of data behind a key."""

    CLOUD_OPTIMISED = "cloud_optimised"
    DATA_INDEX = "data_index"


@dataclass
class Descriptor:
    """One key of a collection.

    On the data-index key, ``lat``, ``lng`` and ``time`` are what its files
    cover; None when no file has it. ``time`` is None on cloud-optimised keys.
    """

    uuid: Final[str]
    dname: Final[str]
    href: Final[str]
    lat: Final[Coordinate]
    lng: Final[Coordinate]
    depth: Final[Depth]
    type: Final[KeyType]
    time: Final[Optional[TimeRange]]

    def __init__(
        self,
        uuid: str,
        dname: str = None,
        href: str = None,
        lat: Coordinate = None,
        lng: Coordinate = None,
        depth: Depth = None,
        type: KeyType = KeyType.CLOUD_OPTIMISED,
        time: TimeRange = None,
    ):
        self.uuid = uuid
        self.dname = dname
        self.href = href
        self.depth = depth
        self.lat = lat
        self.lng = lng
        self.type = type
        self.time = time
