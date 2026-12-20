# ingress-api/app/influx.py
from datetime import datetime
import httpx

# Widening lookbacks for the highwater query. Normally the newest point is
# minutes old, so the first (cheap) window answers; older windows only run
# after a long outage. "0" = all time, as a last resort.
HIGHWATER_LOOKBACKS = ("-1d", "-30d", "0")

class InfluxClient:
    def __init__(self, url: str, token: str, org: str, http: httpx.Client | None = None,
                 query_timeout: float = 20.0,
                 highwater_lookbacks: tuple[str, ...] = HIGHWATER_LOOKBACKS):
        self.url = url.rstrip("/")
        self.org = org
        self.query_timeout = query_timeout
        self.highwater_lookbacks = highwater_lookbacks
        self._http = http or httpx.Client(timeout=30.0)
        self._headers = {"Authorization": f"Token {token}"}

    def write(self, bucket: str, lp: bytes, gzipped: bool = False) -> None:
        headers = dict(self._headers)
        headers["Content-Type"] = "text/plain; charset=utf-8"
        if gzipped:
            headers["Content-Encoding"] = "gzip"
        r = self._http.post(
            f"{self.url}/api/v2/write",
            params={"org": self.org, "bucket": bucket, "precision": "ns"},
            content=lp, headers=headers,
        )
        r.raise_for_status()

    def highwater(self, bucket: str) -> datetime | None:
        """Latest `_time` in `bucket` (up to now), or None if the bucket is empty.

        Tries progressively wider lookbacks and returns the first hit. Any hit
        in [start, now) is the global max over [0, now), so this is exact.
        """
        for start in self.highwater_lookbacks:
            hw = self._max_time(bucket, start)
            if hw is not None:
                return hw
        return None

    def _max_time(self, bucket: str, start: str) -> datetime | None:
        # last() right after range() is pushed down to the storage engine: it
        # reads one point per series instead of materializing every point.
        # (The previous query did keep(_time) + a global sort over the whole
        # bucket, which grew with data volume until it exceeded the timeout.)
        # keep() drops the group key so mixed-type series merge into a single
        # table; max(_time) then picks the newest across all series.
        flux = (f'from(bucket:"{bucket}") |> range(start: {start}) '
                '|> last() |> keep(columns:["_time"]) |> max(column:"_time")')
        headers = dict(self._headers)
        headers["Content-Type"] = "application/vnd.flux"
        headers["Accept"] = "application/csv"
        r = self._http.post(f"{self.url}/api/v2/query", params={"org": self.org},
                            content=flux, headers=headers, timeout=self.query_timeout)
        r.raise_for_status()
        return _last_time_from_csv(r.text)

    def health(self) -> bool:
        try:
            r = self._http.get(f"{self.url}/health")
            return r.status_code == 200 and r.json().get("status") == "pass"
        except (httpx.HTTPError, ValueError):
            return False

def _last_time_from_csv(text: str) -> datetime | None:
    time_col = None
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        cells = line.split(",")
        if line.startswith("#"):
            continue
        if "_time" in cells:               # header row
            time_col = cells.index("_time")
            continue
        if time_col is not None and len(cells) > time_col:
            val = cells[time_col].strip()
            if val:
                return datetime.fromisoformat(val.replace("Z", "+00:00"))
    return None
