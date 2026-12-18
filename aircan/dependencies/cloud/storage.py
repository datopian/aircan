"""Google Cloud Storage utilities."""

import codecs
import concurrent.futures
import csv
import io
import itertools
import logging
import os
import re
import json as _json
from datetime import datetime
from decimal import ROUND_DOWN, ROUND_HALF_UP, Context, Decimal, InvalidOperation
from queue import Queue
from threading import Thread, local as _thread_local
from typing import Optional
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import requests
from frictionless import Detector

from ..utils.schema import sanitize_column_name

logger = logging.getLogger(__name__)

DEFAULT_CHUNK_SIZE = 8 * 1024 * 1024

# fsspec HTTP read tuning for parquet: batches are scanned sequentially, so a
# readahead cache with a large block avoids one range request per small read.
HTTP_BLOCK_SIZE = 32 * 1024 * 1024


# Bytes sniffed from the start of a CSV to detect its encoding before decoding.
ENCODING_DETECT_BYTES = 256 * 1024

# Error handler name for the text reader: bytes that are invalid in the
# detected encoding are read as Windows-1252 instead of aborting the load.
# Excel on Windows saves CSV as cp1252 (e.g. 0xA3 "£", 0x96 "–"), and such
# bytes can sit past the detection window or be mixed into an otherwise
# UTF-8 file.
_FALLBACK_ERROR_HANDLER = "aircan_cp1252_fallback"
_FALLBACK_ENCODING = "cp1252"

# Per-thread count of fallback repairs; the CSV producer runs in its own
# thread, so this is effectively per-stream.
_decode_stats = _thread_local()


def _cp1252_fallback(exc: UnicodeError):
    if not isinstance(exc, UnicodeDecodeError):
        raise exc
    bad = exc.object[exc.start:exc.end]
    out = []
    for b in bad:
        try:
            out.append(bytes([b]).decode(_FALLBACK_ENCODING))
        except UnicodeDecodeError:
            # The five bytes cp1252 leaves undefined (0x81 0x8D 0x8F 0x90 0x9D).
            out.append(bytes([b]).decode("latin-1"))
    _decode_stats.repairs = getattr(_decode_stats, "repairs", 0) + 1
    return "".join(out), exc.end


codecs.register_error(_FALLBACK_ERROR_HANDLER, _cp1252_fallback)


class _PeekedStream:
    """Byte stream that replays an already-read head before the source."""

    def __init__(self, head: bytes, stream):
        self._head = head
        self._stream = stream

    def read(self, size=-1):
        if self._head:
            if size is None or size < 0:
                data, self._head = self._head, b""
                return data + self._stream.read()
            data, self._head = self._head[:size], self._head[size:]
            return data
        return self._stream.read(size)


def detect_text_encoding(head: bytes) -> str:
    """Detect a CSV's encoding from its first bytes (chardet via frictionless).

    ``utf-8`` is reported as ``utf-8-sig`` so an optional BOM is stripped;
    ``latin-1`` is upgraded to its superset ``cp1252`` (chardet often reports
    ISO-8859-1 for Excel output, which would turn 0x96 into a control char).
    """
    encoding = Detector().detect_encoding(head)
    if encoding == "utf-8":
        return "utf-8-sig"
    if encoding in ("iso8859-1", "latin-1", "latin1"):
        return _FALLBACK_ENCODING
    return encoding


def open_text_stream(byte_stream, detect_bytes: int = ENCODING_DETECT_BYTES):
    """Wrap ``byte_stream`` in a text reader using its detected encoding.

    Returns ``(text_stream, encoding)``. Undecodable bytes are repaired via
    :data:`_FALLBACK_ERROR_HANDLER`; see :func:`decode_repairs`.
    """
    head = byte_stream.read(detect_bytes)
    encoding = detect_text_encoding(head)
    _decode_stats.repairs = 0
    reader = codecs.getreader(encoding)(
        _PeekedStream(head, byte_stream), errors=_FALLBACK_ERROR_HANDLER
    )
    return reader, encoding


def decode_repairs() -> int:
    """Number of invalid byte sequences repaired on this thread since open."""
    return getattr(_decode_stats, "repairs", 0)


def _reformat_temporal(value: str, fr_type: str, src_format: str) -> str:
    """Reformat a temporal CSV value from its declared frictionless format to ISO.

    BigQuery's CSV loader does not honour frictionless ``format`` strings — it
    only accepts ISO temporal literals (``YYYY-MM-DD`` for DATE, ``HH:MM:SS``
    for TIME, ISO 8601 for DATETIME/TIMESTAMP). So a column declared
    ``"%d/%m/%Y"`` with values like ``20/04/2022`` must be rewritten to
    ``2022-04-20`` before load.

    ``src_format`` is a Python strptime pattern (frictionless date/datetime/time
    ``format``). Empty values pass through; values that don't match the declared
    format are left unchanged so BigQuery surfaces a clear per-row error rather
    than this silently corrupting them.
    """
    if not value:
        return value
    try:
        dt = datetime.strptime(value, src_format)
    except (ValueError, TypeError):
        return value
    if fr_type == "date":
        return dt.strftime("%Y-%m-%d")
    if fr_type == "time":
        return dt.strftime("%H:%M:%S")
    if fr_type in ("datetime", "timestamp"):
        # ISO 8601 (keeps tz / microseconds if the source format captured them).
        return dt.isoformat()
    # Any other temporal type -> ISO 8601 fallback.
    return dt.isoformat()


def _to_json_array(value):
    """Normalise a frictionless ``array`` value to a JSON array for BigQuery.

    Accepts a JSON array (``["wind","solar"]``, kept as-is) as well as the
    bracketless / unquoted forms publishers commonly write (``wind,solar``,
    ``[wind, solar]``, ``['wind','solar']``), which are split on commas into a
    list of strings. Strings come in from CSV cells and return a JSON string;
    already-parsed lists (JSON sources) pass through. Empty -> NULL.
    """
    if value is None or isinstance(value, list):
        return value
    text = str(value).strip()
    if not text:
        return ""
    try:
        if isinstance(_json.loads(text), list):
            return text
    except ValueError:
        pass
    if text.startswith("[") and text.endswith("]"):
        text = text[1:-1]
    items = [item.strip().strip("'\"").strip() for item in text.split(",")]
    return _json.dumps([item for item in items if item])


def _to_wkt_point(value):
    """Normalise a frictionless ``geopoint`` value to WKT for BigQuery GEOGRAPHY.

    BigQuery only parses WKT / GeoJSON, but frictionless geopoints come as
    ``"lon, lat"`` (default), ``[lon, lat]`` (array) or ``{"lon": .., "lat": ..}``
    (object). All three become ``POINT(lon lat)``; a GeoJSON geometry object is
    passed through as GeoJSON. Anything unrecognised is returned unchanged so
    BigQuery reports a clear per-row error. Empty -> NULL.
    """
    original = value
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return ""
        try:
            value = _json.loads(text)
        except ValueError:
            value = text.split(",")
    if isinstance(value, dict):
        if "type" in value:
            return _json.dumps(value)
        value = [value.get("lon"), value.get("lat")]
    try:
        lon, lat = (float(v) for v in value)
    except (TypeError, ValueError):
        return original
    return f"POINT({lon!r} {lat!r})"


def _to_geojson_geometry(value):
    """Normalise a frictionless ``geojson`` value to a bare geometry for GEOGRAPHY.

    BigQuery only parses GeoJSON *geometries*; a ``Feature`` is unwrapped to its
    geometry and a ``FeatureCollection`` becomes a ``GeometryCollection`` of its
    features' geometries. Geometries (and WKT text) pass through; anything
    unparseable is returned unchanged so BigQuery reports a per-row error.
    Empty -> NULL.
    """
    original = value
    if value is None:
        return None
    if isinstance(value, str):
        if not value.strip():
            return ""
        try:
            value = _json.loads(value)
        except ValueError:
            return original
    if not isinstance(value, dict):
        return original
    if value.get("type") == "Feature":
        value = value.get("geometry")
    elif value.get("type") == "FeatureCollection":
        value = {
            "type": "GeometryCollection",
            "geometries": [
                f.get("geometry") for f in value.get("features") or [] if f.get("geometry")
            ],
        }
    if value is None:
        return None
    return _json.dumps(value)


# BIGNUMERIC, the column type of a `number` field: ±(2^255 / 10^38), with 38
# digits after the decimal point.
_BIGNUMERIC_MAX_TEXT = (
    "578960446186580977117854925043439539266.34992332820282019728792003956564819967"
)
_BIGNUMERIC_MIN_TEXT = (
    "-578960446186580977117854925043439539266.34992332820282019728792003956564819968"
)
_BIGNUMERIC_MAX = Decimal(_BIGNUMERIC_MAX_TEXT)
_BIGNUMERIC_MIN = Decimal(_BIGNUMERIC_MIN_TEXT)
_BIGNUMERIC_STEP = Decimal("1E-38")
_BIGNUMERIC_STEP_TEXT = "0.00000000000000000000000000000000000001"
_BIGNUMERIC_CONTEXT = Context(prec=200)
# At most 37 digits/dots and no exponent: under 38 integer digits and under 38
# decimals, so the value fits exactly. Nearly every cell takes this exit.
_PLAIN_NUMBER = re.compile(r"[+-]?[0-9.]{1,37}")


def _serialisable(value):
    """A fitting value as it came in, except Decimal -> plain text."""
    return format(value, "f") if isinstance(value, Decimal) else value


def _beyond_decimal(text: str, value):
    """Snap number text whose exponent is past what Decimal itself can parse
    (``1e999999999999999999999``); anything else is returned unchanged."""
    try:
        approx = float(text)
    except ValueError:
        return value
    if approx in (float("inf"), float("-inf")):
        return _BIGNUMERIC_MAX_TEXT if approx > 0 else _BIGNUMERIC_MIN_TEXT
    if approx == 0 and re.match(r"[+-]?[0.]*[1-9]", text):
        return "-" + _BIGNUMERIC_STEP_TEXT if text.startswith("-") else _BIGNUMERIC_STEP_TEXT
    return value


def _json_default(value):
    """ijson yields Decimal for non-integer JSON numbers; outside `number`
    columns write them as the float NDJSON parsing would have produced."""
    if isinstance(value, Decimal):
        return float(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def _to_bignumeric_range(value):
    """Snap a `number` cell to the nearest value BIGNUMERIC can hold.

    One out-of-range value fails a whole BigQuery load job, so instead of
    rejecting the file:

    - past the range (``1e+40``, ``inf``) -> the type's max / min;
    - non-zero but too small to keep (``1e-39``) -> ±1e-38, the smallest
      non-zero value. Deliberately not decimal rounding: a non-zero input
      is never stored as 0;
    - more than 38 decimals (``3.83e-38``) -> rounded half away from zero.

    A value that already fits is returned untouched, as is anything that is
    not a number (``abc``, ``nan``, empty) — BigQuery rejects those as before.
    Mirrors the datastore API's write cast, so API writes and ingestion store
    the same value for the same input.
    """
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text or _PLAIN_NUMBER.fullmatch(text):
            return value
        try:
            number = Decimal(text)
        except InvalidOperation:
            return _beyond_decimal(text, value)
    elif isinstance(value, Decimal):
        # ijson (JSON-array sources) yields Decimal, which json.dumps cannot
        # write: every return below hands back text for it instead.
        number = value
    elif isinstance(value, float):
        number = Decimal(repr(value))
    elif isinstance(value, int):
        number = Decimal(value)
    else:
        return value
    if number.is_nan():
        return _serialisable(value)
    if number > _BIGNUMERIC_MAX:
        return _BIGNUMERIC_MAX_TEXT
    if number < _BIGNUMERIC_MIN:
        return _BIGNUMERIC_MIN_TEXT
    if number == 0:
        return _serialisable(value)
    rounded = number.quantize(
        _BIGNUMERIC_STEP, rounding=ROUND_HALF_UP, context=_BIGNUMERIC_CONTEXT
    )
    if rounded == number:
        return _serialisable(value)
    if rounded == 0:
        return _BIGNUMERIC_STEP_TEXT if number > 0 else "-" + _BIGNUMERIC_STEP_TEXT
    return format(rounded, "f")


# Per-cell value casts by frictionless type, applied while streaming so values
# BigQuery can't parse as-is still load. Each takes a raw cell and returns the
# text to write (CSV); JSON sources re-parse array output back into a list.
# Parquet: BigQuery loads a BIGNUMERIC column only from a parquet DECIMAL, so a
# float column is rejected outright and is rewritten as decimal256. One parquet
# decimal has 76 digits, one short of BIGNUMERIC's 39 + 38, so the scale follows
# the file: 38 decimals unless it holds a value of 1e38 or more, then 37.
_PARQUET_DIGITS = 76
_PARQUET_WHOLE_LIMIT = 1e38
_FLOAT_EXACT_MIN = 1e-20  # a float this big keeps all its digits in 37 decimals


def _parquet_abs_below(pf, raw_name: str, bound: float) -> bool:
    """True only when the footer statistics prove every value is inside ±bound."""
    metadata = pf.metadata
    if metadata.num_row_groups == 0:
        return True
    first = metadata.row_group(0)
    index = next(
        (i for i in range(first.num_columns)
         if first.column(i).path_in_schema == raw_name),
        None,
    )
    if index is None:
        return False
    for group in range(metadata.num_row_groups):
        column = metadata.row_group(group).column(index)
        stats = column.statistics
        if stats is None:
            return False
        if not stats.has_min_max:
            if stats.num_values == 0:
                continue
            return False
        if not (-bound < stats.min and stats.max < bound):
            return False
    return True


def _parquet_number_type(pf, raw_name: str, arrow_type):
    """The decimal type a `number` column is rewritten to, or None to copy it
    as it is (integers, and decimals BIGNUMERIC always holds)."""
    if pa.types.is_floating(arrow_type):
        fits = _parquet_abs_below(pf, raw_name, _PARQUET_WHOLE_LIMIT)
        return pa.decimal256(_PARQUET_DIGITS, 38 if fits else 37)
    if pa.types.is_decimal(arrow_type):
        if arrow_type.scale > 38:
            return pa.decimal256(_PARQUET_DIGITS, 38)
        if arrow_type.precision - arrow_type.scale > 38:
            return pa.decimal256(_PARQUET_DIGITS, arrow_type.scale)
    return None


def _toward_zero(number: Decimal, step: Decimal) -> Decimal:
    return number.quantize(step, rounding=ROUND_DOWN, context=_BIGNUMERIC_CONTEXT)


def _parquet_decimal(value, scale: int):
    """One number (text or Decimal) snapped to the BIGNUMERIC range at `scale`
    decimals. NaN has no decimal form and becomes NULL."""
    if value is None:
        return None
    number = Decimal(_to_bignumeric_range(value))
    if number.is_nan():
        return None
    step = Decimal(1).scaleb(-scale)
    rounded = number.quantize(
        step, rounding=ROUND_HALF_UP, context=_BIGNUMERIC_CONTEXT
    )
    if rounded == 0 and number != 0:
        rounded = step.copy_sign(number)
    widest = Decimal(10) ** (_PARQUET_DIGITS - scale) - step
    high = min(_toward_zero(_BIGNUMERIC_MAX, step), widest)
    low = max(_toward_zero(_BIGNUMERIC_MIN, step), -widest)
    return min(max(rounded, low), high)


def _parquet_number_column(column, target):
    """Rewrite one batch of a `number` column as `target` (a decimal256)."""
    if pa.types.is_floating(column.type):
        size = pc.abs(column)
        upper = _PARQUET_WHOLE_LIMIT if target.scale == 38 else 5e38
        exact = pc.or_(
            pc.equal(column, 0),
            pc.and_(pc.greater_equal(size, _FLOAT_EXACT_MIN), pc.less(size, upper)),
        )
        # Always via text, so 0.1 arrives as 0.1 and not the float's binary tail.
        if pc.all(exact).as_py() is not False:
            return pc.cast(pc.cast(column, pa.string()), target)
        column = pc.cast(column, pa.string())
    return pa.array(
        [_parquet_decimal(value, target.scale) for value in column.to_pylist()],
        type=target,
    )


CELL_CASTS = {
    "number": _to_bignumeric_range,
    "array": _to_json_array,
    "geopoint": _to_wkt_point,
    "geojson": _to_geojson_geometry,
}


class HttpToGCSStreamer:
    """Streams an HTTP resource directly to GCS with row numbers injected."""

    def __init__(
        self,
        http_url: str,
        storage_client,
        bucket_name: str,
        object_name: str,
        row_number_column: str,
        ckan_http_session: requests.Session,
        fmt: str,
        start: int = 1,
        timeout: tuple = (10, 1200),
        gcs_chunk_size: int = 32 * 1024 * 1024,
        date_formats: Optional[dict] = None,
        system_columns: Optional[list] = None,
        record_updated_at_column: Optional[str] = None,
        job_timestamp: Optional[datetime] = None,
        field_order: Optional[list] = None,
        cast_columns: Optional[dict] = None,
    ):
        self.http_url = http_url
        self.storage_client = storage_client
        self.bucket_name = bucket_name
        self.object_name = object_name
        self.row_number_column = row_number_column
        self.session = ckan_http_session
        self.fmt = fmt
        self.start = start
        self.timeout = timeout
        self.gcs_chunk_size = gcs_chunk_size
        # When both are set, every streamed row gets a constant
        # record-updated-at column appended LAST, so the load is a single
        # atomic BQ job (no post-load schema patch + backfill UPDATE).
        self.record_updated_at_column = (
            record_updated_at_column if (record_updated_at_column and job_timestamp) else None
        )
        self.job_timestamp = job_timestamp
        # {column_index: (frictionless_type, strptime_format)} for date/datetime/
        # time columns whose declared format isn't already ISO — reformatted to
        # ISO per row so BigQuery can parse them. Index is the 0-based position
        # in the source CSV (matches BigQuery's positional schema mapping).
        self.date_formats = date_formats or {}
        # System-generated column names to strip from the source if present (e.g.
        # the row-number / record-updated-at columns the pipeline injects itself).
        # Matched against raw source header / object keys, so they stay aligned
        # with the (also-stripped) schema descriptor.
        self.system_columns = [str(c).strip() for c in (system_columns or []) if c]
        # Ordered (sanitized) schema field names — system columns excluded — used
        # to align the source to the schema by *name* instead of source position.
        # When set, every format emits its data columns in exactly this order,
        # pulling each value from the source by matching (sanitized) name: a field
        # missing from the source becomes NULL, an extra source field is dropped.
        # This lets append/upsert accept files whose columns are reordered, added
        # (anywhere, not just at the end), or omitted, so data always lands in the
        # BigQuery column of the matching name. date_formats is keyed by the
        # descriptor field index, which equals this output order, so it stays
        # aligned. When None, the legacy behaviour (follow the source order) runs.
        self.field_order = (
            [str(c).strip() for c in field_order] if field_order else None
        )
        # {column_index: frictionless_type} for columns whose values need a
        # CELL_CASTS rewrite (array -> JSON array, geopoint -> WKT). Keyed like
        # date_formats; JSON sources look the same columns up by name.
        self.cast_columns = {
            idx: fr_type
            for idx, fr_type in (cast_columns or {}).items()
            if fr_type in CELL_CASTS
        }
        self.cast_names = {
            self.field_order[idx]: fr_type
            for idx, fr_type in self.cast_columns.items()
            if self.field_order and idx < len(self.field_order)
        }

    def _blob(self):
        return self.storage_client.bucket(self.bucket_name).blob(self.object_name)

    def _align_obj(self, obj: dict) -> dict:
        """Project a source JSON object onto the schema's field order.

        With ``field_order`` set, returns a dict with exactly the schema fields,
        in schema order, pulling each value from the source by sanitized key
        (missing -> None -> NULL, extras dropped). Without it, falls back to the
        legacy behaviour: keep the source keys, dropping only system columns.
        """
        if self.field_order is not None:
            src = {sanitize_column_name(str(k)): v for k, v in obj.items()}
            out = {name: src.get(name) for name in self.field_order}
            for name, fr_type in self.cast_names.items():
                value = CELL_CASTS[fr_type](out[name])
                if value == "" and fr_type != "number":
                    value = None
                elif fr_type == "array" and isinstance(value, str):
                    value = _json.loads(value)
                out[name] = value
            return out
        return {
            k: v for k, v in obj.items()
            if str(k).strip() not in self.system_columns
        }

    def _stream_parquet(self) -> str:
        import fsspec

        headers = dict(self.session.headers)
        with fsspec.open(
            self.http_url,
            "rb",
            headers=headers,
            block_size=HTTP_BLOCK_SIZE,
            cache_type="readahead",
        ) as f:
            pf = pq.ParquetFile(f)
            original_schema = pf.schema_arrow
            # `number` columns BigQuery can't load as written -> decimal type.
            number_types: dict = {}
            if self.field_order is not None:
                # Name-based alignment: emit columns in schema order, renamed to
                # their sanitized (BigQuery-safe) names so BigQuery maps them to
                # the load schema by name. Extra source columns are dropped;
                # schema fields absent from the source are simply omitted here and
                # filled as NULL by BigQuery from the explicit load schema.
                src_by_sani = {
                    sanitize_column_name(field.name): field.name
                    for field in original_schema
                }
                pairs = [
                    (name, src_by_sani[name])
                    for name in self.field_order
                    if name in src_by_sani
                ]
                keep_src = [raw for _, raw in pairs]
                for sani, raw in pairs:
                    if self.cast_names.get(sani) == "number":
                        target = _parquet_number_type(
                            pf, raw, original_schema.field(raw).type
                        )
                        if target is not None:
                            number_types[raw] = target
                data_fields = [
                    pa.field(
                        sani, number_types.get(raw, original_schema.field(raw).type)
                    )
                    for sani, raw in pairs
                ]
            else:
                # Legacy: keep source order, drop only system columns.
                keep_src = [
                    field.name
                    for field in original_schema
                    if field.name.strip() not in self.system_columns
                ]
                data_fields = [original_schema.field(n) for n in keep_src]
            ts_type = pa.timestamp("us", tz="UTC")  # tz-aware -> BQ TIMESTAMP
            new_fields = [pa.field(self.row_number_column, pa.int64())] + data_fields
            if self.record_updated_at_column:
                new_fields.append(pa.field(self.record_updated_at_column, ts_type))
                ts_scalar = pa.scalar(self.job_timestamp, type=ts_type)
            new_schema = pa.schema(new_fields)
            counter = self.start
            total_rows = 0
            with self._blob().open("wb", chunk_size=self.gcs_chunk_size) as gcs_out:
                with pq.ParquetWriter(gcs_out, new_schema) as writer:
                    for batch in pf.iter_batches(columns=keep_src):
                        num_rows = len(batch)
                        row_nums = pa.array(
                            range(counter, counter + num_rows), type=pa.int64()
                        )
                        arrays = [row_nums] + [
                            _parquet_number_column(batch.column(n), number_types[n])
                            if n in number_types
                            else batch.column(n)
                            for n in keep_src
                        ]
                        if self.record_updated_at_column:
                            arrays.append(pa.repeat(ts_scalar, num_rows))
                        new_batch = pa.RecordBatch.from_arrays(
                            arrays, schema=new_schema
                        )
                        writer.write_batch(new_batch)
                        counter += num_rows
                        total_rows += num_rows

        logger.info(
            "Streamed HTTP Parquet with row numbers: %s -> gs://%s/%s (rows=%d)",
            self.http_url,
            self.bucket_name,
            self.object_name,
            total_rows,
        )
        return f"gs://{self.bucket_name}/{self.object_name}"

    def _stream_csv(self) -> str:
        # Read with the source delimiter (tab for TSV), but always WRITE comma:
        # the BigQuery load treats both csv and tsv as CSV with the default comma
        # delimiter, so TSV must be normalised to comma-separated on the way out.
        in_sep = "\t" if self.fmt == "tsv" else ","
        queue: Queue = Queue(maxsize=4)
        sentinel = object()
        exc_holder: list = [None]
        rows_written: list = [0]

        updated_col = self.record_updated_at_column
        updated_iso = self.job_timestamp.isoformat() if updated_col else None

        def producer():
            try:
                counter = self.start
                with self.session.get(self.http_url, stream=True, timeout=self.timeout) as resp:
                    resp.raise_for_status()
                    resp.raw.decode_content = True
                    # Detect the source encoding (Excel exports are often
                    # Windows-1252, not UTF-8) and decode with it; the CSV
                    # writer below always emits UTF-8 for BigQuery.
                    text_in, encoding = open_text_stream(resp.raw)
                    logger.info("CSV source encoding detected: %s", encoding)
                    reader = csv.reader(text_in, delimiter=in_sep)

                    buf = io.StringIO()
                    writer = csv.writer(buf, delimiter=",")

                    # Decide the output columns and the source position feeding
                    # each. `out_names` is the emitted order; `keep_idx[k]` is the
                    # source-row index for output column k (None => the source
                    # lacks that column, emitted as "" -> NULL). date_formats
                    # reformats declared date/time columns to ISO so BigQuery can
                    # parse them.
                    header = next(reader, [])
                    if self.field_order is not None:
                        # Name-based alignment: emit columns in schema order,
                        # pulling each from the source by sanitized header name
                        # (so "Price (GBP)" in the file matches the "Price_GBP"
                        # schema field). Robust to reordered / added / omitted
                        # source columns.
                        src_index = {
                            sanitize_column_name(n): i for i, n in enumerate(header)
                        }
                        out_names = list(self.field_order)
                        keep_idx = [src_index.get(n) for n in out_names]
                    else:
                        # Legacy: keep the source's own order, drop system columns.
                        keep = [
                            i for i, n in enumerate(header)
                            if n.strip() not in self.system_columns
                        ]
                        out_names = [header[i] for i in keep]
                        keep_idx = keep
                    out_header = [self.row_number_column] + out_names
                    if updated_col:
                        out_header.append(updated_col)
                    writer.writerow(out_header)

                    for row in reader:
                        out = [
                            row[i] if (i is not None and i < len(row)) else ""
                            for i in keep_idx
                        ]
                        for idx, (fr_type, src_fmt) in self.date_formats.items():
                            if idx < len(out):
                                out[idx] = _reformat_temporal(out[idx], fr_type, src_fmt)
                        for idx, fr_type in self.cast_columns.items():
                            if idx < len(out):
                                out[idx] = CELL_CASTS[fr_type](out[idx])
                        # Constant record-updated-at appended after reformatting so
                        # the index-based date_formats can never touch it.
                        if updated_col:
                            out.append(updated_iso)
                        writer.writerow([counter] + out)
                        counter += 1

                        if buf.tell() >= self.gcs_chunk_size:
                            queue.put(buf.getvalue().encode("utf-8"))
                            buf.seek(0)
                            buf.truncate(0)

                    if buf.tell() > 0:
                        queue.put(buf.getvalue().encode("utf-8"))

                    rows_written[0] = counter - self.start
                    repairs = decode_repairs()
                    if repairs:
                        logger.warning(
                            "CSV source %s: %d byte sequence(s) invalid in %s "
                            "were read as %s",
                            self.http_url, repairs, encoding, _FALLBACK_ENCODING,
                        )
            except Exception as e:
                exc_holder[0] = e
            finally:
                queue.put(sentinel)

        Thread(target=producer, daemon=True).start()

        with self._blob().open("wb", chunk_size=self.gcs_chunk_size) as gcs_out:
            while True:
                chunk = queue.get()
                if chunk is sentinel:
                    break
                gcs_out.write(chunk)

        if exc_holder[0]:
            raise exc_holder[0]

        logger.info(
            "Streamed HTTP CSV/TSV with row numbers: %s -> gs://%s/%s (rows=%d)",
            self.http_url,
            self.bucket_name,
            self.object_name,
            rows_written[0],
        )
        return f"gs://{self.bucket_name}/{self.object_name}"

    def _stream_ndjson(self) -> str:
        counter = self.start
        updated_col = self.record_updated_at_column
        updated_iso = self.job_timestamp.isoformat() if updated_col else None
        with self.session.get(
            self.http_url, stream=True, timeout=self.timeout
        ) as response:
            response.raise_for_status()
            with self._blob().open("wb", chunk_size=self.gcs_chunk_size) as gcs_out:
                for raw_line in response.iter_lines():
                    if not raw_line:
                        continue
                    obj = _json.loads(raw_line)
                    obj = self._align_obj(obj)
                    obj = {self.row_number_column: counter, **obj}
                    if updated_col:
                        obj[updated_col] = updated_iso
                    gcs_out.write(_json.dumps(obj).encode("utf-8") + b"\n")
                    counter += 1

        logger.info(
            "Streamed HTTP NDJSON with row numbers: %s -> gs://%s/%s (rows=%d)",
            self.http_url,
            self.bucket_name,
            self.object_name,
            counter - self.start,
        )
        return f"gs://{self.bucket_name}/{self.object_name}"

    def _stream_json_array(self) -> str:
        import ijson

        counter = self.start
        updated_col = self.record_updated_at_column
        updated_iso = self.job_timestamp.isoformat() if updated_col else None
        with self.session.get(
            self.http_url, stream=True, timeout=self.timeout
        ) as response:
            response.raise_for_status()
            response.raw.decode_content = True
            with self._blob().open("wb", chunk_size=self.gcs_chunk_size) as gcs_out:
                for obj in ijson.items(response.raw, "item"):
                    obj = self._align_obj(obj)
                    out = {self.row_number_column: counter, **obj}
                    if updated_col:
                        out[updated_col] = updated_iso
                    gcs_out.write(
                        _json.dumps(out, default=_json_default).encode("utf-8") + b"\n"
                    )
                    counter += 1

        logger.info(
            "Streamed HTTP JSON array with row numbers: %s -> gs://%s/%s (rows=%d)",
            self.http_url,
            self.bucket_name,
            self.object_name,
            counter - self.start,
        )
        return f"gs://{self.bucket_name}/{self.object_name}"

    def stream(self) -> str:
        """Dispatch to the correct method based on fmt set at construction."""
        if self.fmt == "parquet":
            return self._stream_parquet()
        if self.fmt in ["ndjson", "jsonl"]:
            return self._stream_ndjson()
        if self.fmt == "json":
            return self._stream_json_array()
        return self._stream_csv()


def read_parquet_footer_schema(http_url: str, session: requests.Session):
    """Read a remote parquet file's arrow schema from its footer only.

    Uses HTTP range requests (~KBs) instead of downloading the whole file —
    unlike frictionless's parquet parser — and carries the session's auth
    headers so private CKAN resources work.
    """
    import fsspec

    with fsspec.open(http_url, "rb", headers=dict(session.headers)) as f:
        return pq.ParquetFile(f).schema_arrow


def is_http_url(value: str) -> bool:
    """Check if value is a valid HTTP/HTTPS URL."""
    try:
        parsed = urlparse(value)
        return parsed.scheme in ("http", "https") and bool(parsed.netloc)
    except Exception:
        return False


def filename_from_resource(resource_dict: dict) -> str:
    """Return the export filename for a resource.

    Uses the filename from the resource URL if available,
    falls back to resource_id.csv.
    """
    resource_id = resource_dict.get("id") or "unknown"
    url = resource_dict.get("url", "")
    name = (
        unquote(os.path.basename(urlparse(url).path))
        if is_http_url(url)
        else os.path.basename(url)
    )
    return name or f"{resource_id}.csv"


def gcs_object_name(
    source: str, resource_id: str, gcs_prefix: str, run_suffix: str = ""
) -> str:
    """Generate GCS object name from source and resource ID.

    run_suffix (e.g. a sanitized Airflow run_id) isolates concurrent runs of
    the same resource so they can't overwrite or clean up each other's object.
    """
    name = (
        unquote(os.path.basename(urlparse(source).path))
        if is_http_url(source)
        else os.path.basename(source)
    )
    filename = (name or resource_id).replace("/", "_")
    if run_suffix:
        return f"{gcs_prefix}/{resource_id}/{run_suffix}/{filename}"
    return f"{gcs_prefix}/{resource_id}/{filename}"


def upload_gcs_to_s3(
    gcs_client,
    gcs_uri: str,
    s3_client,
    s3_bucket: str,
    s3_key: str,
    delete_after_upload: bool = True,
    max_concurrency: int = 10,
    chunk_size: int = 32 * 1024 * 1024,  # 32 MB per part
) -> str:
    """Copy a GCS object to S3 using parallel byte-range reads + S3 multipart upload.

    Opens N simultaneous GCS range-read connections (one per multipart part) and
    uploads each part to S3 concurrently — saturates both GCS read and S3 write
    bandwidth simultaneously.  No intermediate disk.  Memory usage is bounded by
    max_concurrency * chunk_size (default ~320 MB).

    gcs_uri: exact gs:// URI, e.g. gs://bucket/prefix/export.csv.
    delete_after_upload: delete the GCS object after a successful upload.
    max_concurrency: parallel part workers (GCS reads + S3 part uploads).
    chunk_size: bytes per part; must be >= 5 MB (S3 minimum).
    Returns the s3:// URI.
    """
    parsed = urlparse(gcs_uri)
    gcs_bucket_name = parsed.netloc
    blob_name = parsed.path.lstrip("/")

    blob = gcs_client.bucket(gcs_bucket_name).blob(blob_name)
    blob.reload()  # fetch size metadata
    total_size = blob.size

    # Fall back to single-stream for small files (avoids multipart overhead)
    if total_size <= chunk_size:
        with blob.open("rb") as f:
            s3_client.upload_fileobj(f, s3_bucket, s3_key)
        uri = f"s3://{s3_bucket}/{s3_key}"
        logger.info(
            "Uploaded %s -> %s (single-stream, %d bytes)", gcs_uri, uri, total_size
        )
        if delete_after_upload:
            try:
                blob.delete()
            except Exception as e:
                logger.warning("GCS delete failed for %s: %s", gcs_uri, e)
        return uri

    num_parts = (total_size + chunk_size - 1) // chunk_size
    mpu = s3_client.create_multipart_upload(Bucket=s3_bucket, Key=s3_key)
    upload_id = mpu["UploadId"]

    def _upload_part(part_number: int, start: int, end: int):
        # GCS range: start inclusive, end inclusive
        data = blob.download_as_bytes(start=start, end=end)
        resp = s3_client.upload_part(
            Bucket=s3_bucket,
            Key=s3_key,
            UploadId=upload_id,
            PartNumber=part_number,
            Body=data,
        )
        return {"PartNumber": part_number, "ETag": resp["ETag"]}

    parts = []
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_concurrency) as pool:
            futures = {
                pool.submit(
                    _upload_part,
                    i + 1,
                    i * chunk_size,
                    min((i + 1) * chunk_size - 1, total_size - 1),
                ): i
                + 1
                for i in range(num_parts)
            }
            for future in concurrent.futures.as_completed(futures):
                parts.append(future.result())

        parts.sort(key=lambda p: p["PartNumber"])
        s3_client.complete_multipart_upload(
            Bucket=s3_bucket,
            Key=s3_key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )
    except Exception:
        s3_client.abort_multipart_upload(
            Bucket=s3_bucket, Key=s3_key, UploadId=upload_id
        )
        raise

    uri = f"s3://{s3_bucket}/{s3_key}"
    logger.info(
        "Copied %s -> %s (%d bytes, %d parts, concurrency=%d)",
        gcs_uri,
        uri,
        total_size,
        num_parts,
        max_concurrency,
    )
    if delete_after_upload:
        try:
            blob.delete()
            logger.info("Deleted GCS export object: %s", gcs_uri)
        except Exception as e:
            logger.warning("GCS delete failed for %s: %s", gcs_uri, e)
    return uri


def _gcs_compose_recursive(bucket_obj, blobs: list, dest_name: str):
    """Compose blobs into dest_name, handling >32 sources via recursive batching.

    GCS compose supports a maximum of 32 source objects per call.
    For larger lists this function composes in batches and then recursively
    composes the intermediate results.
    Returns the composed blob object.
    """
    MAX_COMPOSE = 32

    if len(blobs) <= MAX_COMPOSE:
        dest_blob = bucket_obj.blob(dest_name)
        dest_blob.compose(blobs)
        return dest_blob

    intermediates = []
    for i in range(0, len(blobs), MAX_COMPOSE):
        chunk = blobs[i : i + MAX_COMPOSE]
        inter_blob = bucket_obj.blob(f"{dest_name}_batch_{i}")
        inter_blob.compose(chunk)
        intermediates.append(inter_blob)

    result = _gcs_compose_recursive(bucket_obj, intermediates, dest_name)

    for b in intermediates:
        try:
            b.delete()
        except Exception as e:
            logger.warning("GCS delete failed for intermediate blob %s: %s", b.name, e)

    return result


def compose_gcs_shards_to_s3(
    gcs_client,
    gcs_uri_wildcard: str,
    header_row: Optional[str],
    s3_client,
    s3_bucket: str,
    s3_key: str,
    delete_after_upload: bool = True,
) -> str:
    """Compose GCS export shards into a single GCS object, optionally prepend header, then upload to S3.

    For CSV: pass header_row as the CSV header string — it is prepended via GCS compose.
    For JSON (NDJSON): pass header_row=None — shards are composed directly (NDJSON concat is valid).
    Returns the s3:// URI.
    """
    parsed = urlparse(gcs_uri_wildcard)
    gcs_bucket_name = parsed.netloc
    blob_path = parsed.path.lstrip("/")
    prefix = blob_path.split("*")[0]

    bucket_obj = gcs_client.bucket(gcs_bucket_name)

    # Derive temp blob names early so we can exclude them from the shard list.
    # This prevents leftover blobs from a previous failed run being included in
    # compose on retry, which would silently corrupt the output.
    _, _ext = os.path.splitext(s3_key)
    _ext = _ext or ".csv"
    header_blob_name = f"{prefix}_header{_ext}"
    composed_blob_name = f"{prefix}_composed{_ext}"
    _temp_names = {header_blob_name, composed_blob_name}

    blobs = sorted(
        [b for b in bucket_obj.list_blobs(prefix=prefix) if b.name not in _temp_names],
        key=lambda b: b.name,
    )

    if not blobs:
        raise FileNotFoundError(f"No GCS objects found matching {gcs_uri_wildcard}")

    logger.info(
        "Composing %d GCS shard(s)%s for %s -> s3://%s/%s",
        len(blobs),
        " with header" if header_row else "",
        gcs_uri_wildcard,
        s3_bucket,
        s3_key,
    )

    header_blob = None
    composed_blob = None
    upload_succeeded = False
    try:
        if header_row:
            # Upload header as a tiny GCS blob (CSV only)
            header_blob = bucket_obj.blob(header_blob_name)
            header_blob.upload_from_string(header_row.encode("utf-8"))
            compose_sources = [header_blob] + blobs
        else:
            compose_sources = blobs

        composed_blob = _gcs_compose_recursive(
            bucket_obj, compose_sources, composed_blob_name
        )
        composed_uri = f"gs://{gcs_bucket_name}/{composed_blob.name}"
        logger.info("GCS compose complete: %s", composed_uri)

        s3_uri = upload_gcs_to_s3(
            gcs_client,
            composed_uri,
            s3_client,
            s3_bucket,
            s3_key,
            delete_after_upload=True,  # deletes composed_blob on success
        )
        upload_succeeded = True
    finally:
        if header_blob:
            try:
                header_blob.delete()
            except Exception as e:
                logger.warning(
                    "GCS delete failed for header blob %s: %s", header_blob_name, e
                )
        # If upload failed, composed_blob was not deleted by upload_gcs_to_s3 — clean it up
        # so retries start clean and don't accumulate stale GCS objects.
        if not upload_succeeded and composed_blob is not None:
            try:
                composed_blob.delete()
                logger.info(
                    "Cleaned up composed blob after failed upload: %s",
                    composed_blob_name,
                )
            except Exception as e:
                logger.warning(
                    "GCS delete failed for composed blob %s: %s", composed_blob_name, e
                )

    if delete_after_upload:
        for blob in blobs:
            try:
                blob.delete()
                logger.info("Deleted GCS shard: gs://%s/%s", gcs_bucket_name, blob.name)
            except Exception as e:
                logger.warning(
                    "GCS delete failed for gs://%s/%s: %s",
                    gcs_bucket_name,
                    blob.name,
                    e,
                )

    return s3_uri


def upload_parquet_shards_to_s3(
    gcs_client,
    gcs_uri_wildcard: str,
    s3_client,
    s3_bucket: str,
    s3_key: str,
    delete_after_upload: bool = True,
) -> str:
    """Upload Parquet shards from GCS to S3 individually.

    Parquet files cannot be concatenated (each is a self-contained binary file
    with header/footer metadata), so each GCS shard is uploaded as a separate
    S3 object.

    Single shard  → uses s3_key as-is.
    Multiple shards → uses s3_key stem with zero-padded suffix (_001, _002, …).

    Returns the s3:// URI of the first uploaded object.
    """
    parsed = urlparse(gcs_uri_wildcard)
    gcs_bucket_name = parsed.netloc
    blob_path = parsed.path.lstrip("/")
    prefix = blob_path.split("*")[0]

    bucket_obj = gcs_client.bucket(gcs_bucket_name)
    blobs = sorted(bucket_obj.list_blobs(prefix=prefix), key=lambda b: b.name)

    if not blobs:
        raise FileNotFoundError(f"No GCS objects found matching {gcs_uri_wildcard}")

    logger.info(
        "Uploading %d Parquet shard(s) to s3://%s/%s",
        len(blobs),
        s3_bucket,
        s3_key,
    )

    stem, ext = os.path.splitext(s3_key)
    first_uri = None
    for i, blob in enumerate(blobs):
        shard_key = s3_key if len(blobs) == 1 else f"{stem}_{i + 1:03d}{ext}"
        gcs_uri = f"gs://{gcs_bucket_name}/{blob.name}"
        uri = upload_gcs_to_s3(
            gcs_client,
            gcs_uri,
            s3_client,
            s3_bucket,
            shard_key,
            delete_after_upload=delete_after_upload,
        )
        if first_uri is None:
            first_uri = uri

    return first_uri
