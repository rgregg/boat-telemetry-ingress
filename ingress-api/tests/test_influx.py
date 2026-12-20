# ingress-api/tests/test_influx.py
import httpx, pytest
from app.influx import InfluxClient

def _client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://influx:8086")

def test_write_posts_lp_to_bucket():
    seen = {}
    def handler(req):
        seen["url"] = str(req.url); seen["body"] = req.content; seen["auth"] = req.headers.get("authorization")
        return httpx.Response(204)
    ic = InfluxClient("http://influx:8086", "tok", "org", http=_client(handler))
    ic.write("bucket_a", b"cpu load=1 1")
    assert "/api/v2/write" in seen["url"]
    assert "bucket=bucket_a" in seen["url"] and "org=org" in seen["url"]
    assert seen["auth"] == "Token tok"
    assert seen["body"] == b"cpu load=1 1"

def test_write_raises_on_error_status():
    ic = InfluxClient("http://influx:8086", "tok", "org",
                      http=_client(lambda r: httpx.Response(500, text="boom")))
    with pytest.raises(httpx.HTTPStatusError):
        ic.write("b", b"x f=1 1")

def test_highwater_parses_latest_time():
    csv = ("#datatype,string,long,dateTime:RFC3339\n"
           ",result,table,_time\n"
           ",_result,0,2026-06-14T18:40:00Z\n")
    ic = InfluxClient("http://influx:8086", "tok", "org",
                      http=_client(lambda r: httpx.Response(200, text=csv)))
    hw = ic.highwater("bucket_a")
    assert hw is not None and hw.isoformat() == "2026-06-14T18:40:00+00:00"

def test_highwater_returns_none_when_empty():
    ic = InfluxClient("http://influx:8086", "tok", "org",
                      http=_client(lambda r: httpx.Response(200, text="\r\n")))
    assert ic.highwater("bucket_a") is None

def test_health_true_on_pass():
    ic = InfluxClient("http://influx:8086", "tok", "org",
                      http=_client(lambda r: httpx.Response(200, json={"status": "pass"})))
    assert ic.health() is True

def test_health_false_on_failure():
    ic = InfluxClient("http://influx:8086", "tok", "org",
                      http=_client(lambda r: httpx.Response(503)))
    assert ic.health() is False

def test_write_sends_gzip_encoding_when_flagged():
    seen = {}
    def handler(req):
        seen["enc"] = req.headers.get("content-encoding")
        return httpx.Response(204)
    ic = InfluxClient("http://influx:8086", "tok", "org", http=_client(handler))
    ic.write("b", b"x f=1 1", gzipped=True)
    assert seen["enc"] == "gzip"

def test_health_false_when_status_is_fail():
    ic = InfluxClient("http://influx:8086", "tok", "org",
                      http=_client(lambda r: httpx.Response(200, json={"status": "fail"})))
    assert ic.health() is False

def test_health_false_on_non_json_body():
    ic = InfluxClient("http://influx:8086", "tok", "org",
                      http=_client(lambda r: httpx.Response(200, text="OK")))
    assert ic.health() is False

def test_highwater_raises_on_error_status():
    ic = InfluxClient("http://influx:8086", "tok", "org",
                      http=_client(lambda r: httpx.Response(500)))
    with pytest.raises(httpx.HTTPStatusError):
        ic.highwater("b")

# --- highwater query shape (regression: unbounded full-bucket sort timed out) ---

_HW_CSV = ("#datatype,string,long,dateTime:RFC3339\n"
           ",result,table,_time\n"
           ",_result,0,{t}\n")

def _recording_client(responses):
    """Return (client, seen) where each query pops the next CSV body from `responses`."""
    seen = []
    def handler(req):
        seen.append({"flux": req.content.decode(), "timeout": req.extensions.get("timeout")})
        return httpx.Response(200, text=responses.pop(0) if responses else "\r\n")
    return _client(handler), seen

def test_highwater_query_is_bounded_and_uses_last_not_sort():
    http, seen = _recording_client([_HW_CSV.format(t="2026-12-20T12:07:51Z")])
    ic = InfluxClient("http://influx:8086", "tok", "org", http=http)
    hw = ic.highwater("bucket_a")
    assert hw.isoformat() == "2026-12-20T12:07:51+00:00"
    assert len(seen) == 1
    flux = seen[0]["flux"]
    assert 'from(bucket:"bucket_a")' in flux
    assert "range(start: -1d)" in flux
    assert "last()" in flux
    # The old query sorted every point in the bucket; it must never come back.
    assert "sort(" not in flux and "range(start: 0)" not in flux

def test_highwater_widens_lookback_until_data_found():
    http, seen = _recording_client(["\r\n", "\r\n", _HW_CSV.format(t="2025-01-02T03:04:05Z")])
    ic = InfluxClient("http://influx:8086", "tok", "org", http=http)
    hw = ic.highwater("bucket_a")
    assert hw.isoformat() == "2025-01-02T03:04:05+00:00"
    starts = [s["flux"].split("range(start: ")[1].split(")")[0] for s in seen]
    assert starts == ["-1d", "-30d", "0"]

def test_highwater_none_after_all_lookbacks_empty():
    http, seen = _recording_client([])
    ic = InfluxClient("http://influx:8086", "tok", "org", http=http)
    assert ic.highwater("bucket_a") is None
    assert len(seen) == 3

def test_highwater_uses_configured_query_timeout():
    http, seen = _recording_client([_HW_CSV.format(t="2026-12-20T12:07:51Z")])
    ic = InfluxClient("http://influx:8086", "tok", "org", http=http, query_timeout=12.5)
    ic.highwater("bucket_a")
    assert seen[0]["timeout"]["read"] == 12.5

def test_highwater_custom_lookbacks():
    http, seen = _recording_client([])
    ic = InfluxClient("http://influx:8086", "tok", "org", http=http,
                      highwater_lookbacks=("-6h", "0"))
    ic.highwater("b")
    assert ["range(start: -6h)" in seen[0]["flux"], "range(start: 0)" in seen[1]["flux"]] == [True, True]
