"""OTLP protobuf sizes, as ptrace.ProtoMarshaler counts them, recomputed from the shadow's OTLP JSON and from a Jaeger export span.

`span_entry_*` is a Span message with its framing inside ScopeSpans.spans (field 2); the ResourceSpans / ScopeSpans wrappers with the
resource and the scope are counted by `resource_framing` and `scope_framing`: a span the agent holds leaves alone with its resource
and its own scope, a span that stays in its SDK batch shares them with the batch's other kept spans.  A record (the agent's
reduceToRecord: ids, times, kind, name, status, _br / _d and the reason mark) is `record_entry_otlp`.  The cap gate adds its
slobudget.admit_ns stamp after the agent, counted by `ADMIT_STAMP`."""
from __future__ import annotations

import base64


def vl(n: int) -> int:
    """varint length (a negative int64 takes 10 bytes)"""
    if n < 0:
        return 10
    k = 1
    while n >= 0x80:
        n >>= 7
        k += 1
    return k


def ld(payload: int) -> int:
    """a length-delimited field with a one-byte tag"""
    return 1 + vl(payload) + payload


def kv(key: str, anyvalue: int) -> int:
    """an attributes entry: tag, length, KeyValue{key, value}"""
    return ld(ld(len(key.encode("utf-8"))) + ld(anyvalue))


ADMIT_STAMP = kv("slobudget.admit_ns", 1 + vl(1_795_000_000_000_000_000))      # the cap gate's int64 stamp


def anyvalue_otlp(v: dict) -> int:
    (ty, x), = v.items()
    if ty == "stringValue":
        return ld(len(x.encode("utf-8")))
    if ty == "boolValue":
        return 2
    if ty == "intValue":
        return 1 + vl(int(x))
    if ty == "doubleValue":
        return 9
    if ty == "bytesValue":
        return ld(len(base64.b64decode(x)))
    raise ValueError(ty)


_STATUS = {"STATUS_CODE_UNSET": 0, "STATUS_CODE_OK": 1, "STATUS_CODE_ERROR": 2, "UNSET": 0, "OK": 1, "ERROR": 2}


def status_size(code, message: str = "") -> int:
    """the Status field (always serialised): message (2), code (3, an enum, absent when unset)"""
    c = _STATUS.get(code, 0) if isinstance(code, str) else int(code or 0)
    return ld((2 if c else 0) + (ld(len(message.encode("utf-8"))) if message else 0))


def _fixed(sp_has_parent: bool, name: str, trace_state: str, flags: int, status: int = 2) -> int:
    n = 18 + 10 + (10 if sp_has_parent else 0)                  # trace id, span id, parent span id (an empty one is not written:
                                                                # the gate's bytes against this model show no 2 B per root)
    if trace_state:
        n += ld(len(trace_state.encode("utf-8")))
    n += ld(len(name.encode("utf-8"))) + 2 + 9 + 9 + status     # name, kind, start, end, status
    if flags:
        n += 6
    return n


def _dropped(sp: dict, keys=("droppedAttributesCount", "droppedEventsCount", "droppedLinksCount")) -> int:
    return sum(1 + vl(int(sp.get(k) or 0)) for k in keys if int(sp.get(k) or 0))


def _attrs(attrs) -> int:
    return sum(kv(a["key"], anyvalue_otlp(a["value"])) for a in attrs or ())


def _status_otlp(sp: dict) -> int:
    st = sp.get("status") or {}
    return status_size(st.get("code", 0), st.get("message", ""))


def span_entry_otlp(sp: dict) -> int:
    """one OTLP JSON span (the shadow) as a ScopeSpans.spans entry, as the SDK sent it: attributes, events, links, status"""
    n = _fixed(bool(sp.get("parentSpanId")), sp.get("name", ""), sp.get("traceState", ""), int(sp.get("flags") or 0), _status_otlp(sp))
    n += _attrs(sp.get("attributes")) + _dropped(sp)
    for ev in sp.get("events") or ():
        n += ld((9 if int(ev.get("timeUnixNano") or 0) else 0) + (ld(len(ev["name"].encode("utf-8"))) if ev.get("name") else 0)
                + _attrs(ev.get("attributes")) + _dropped(ev, ("droppedAttributesCount",)))
    for lk in sp.get("links") or ():
        n += ld(18 + 10 + (ld(len(lk["traceState"].encode("utf-8"))) if lk.get("traceState") else 0) + _attrs(lk.get("attributes"))
                + _dropped(lk, ("droppedAttributesCount",)) + (6 if int(lk.get("flags") or 0) else 0))
    return ld(n)


def record_entry_otlp(sp: dict, reason: str = "ckpt_record") -> int:
    """the span reduced to a record (reduceToRecord: of its attributes _br and _d, no events or links; ids, times, kind, name and
    status stay), with the reason mark, before the cap gate's stamp"""
    n = _fixed(bool(sp.get("parentSpanId")), sp.get("name", ""), sp.get("traceState", ""), int(sp.get("flags") or 0), _status_otlp(sp))
    n += sum(kv(a["key"], anyvalue_otlp(a["value"])) for a in sp.get("attributes") or () if a.get("key") in ("_br", "_d"))
    n += kv("slobudget.reason", ld(len(reason))) + _dropped(sp)
    return ld(n)


def resource_framing(rs: dict) -> int:
    """a ResourceSpans wrapper with its resource (two-byte length assumed)"""
    res = rs.get("resource") or {}
    return ld(_attrs(res.get("attributes")) + _dropped(res, ("droppedAttributesCount",))) + 3


def scope_framing(ss: dict) -> int:
    """a ScopeSpans wrapper with its scope (two-byte length assumed)"""
    sc = ss.get("scope") or {}
    body = (ld(len(sc["name"].encode("utf-8"))) if sc.get("name") else 0) + (ld(len(sc["version"].encode("utf-8"))) if sc.get("version") else 0)
    body += _attrs(sc.get("attributes")) + _dropped(sc, ("droppedAttributesCount",))
    return ld(body) + 3


_NOT_ATTR = {"span.kind", "otel.scope.name", "otel.scope.version", "otel.status_code", "otel.status_description", "w3c.tracestate",
             "error", "internal.span.format"}


def _anyvalue_jaeger(t: dict) -> int:
    ty, v = t.get("type"), t.get("value")
    if ty == "string":
        return ld(len(str(v).encode("utf-8")))
    if ty == "bool":
        return 2
    if ty == "int64":
        return 1 + vl(int(v))
    if ty == "float64":
        return 9
    if ty == "binary":
        return ld(len(base64.b64decode(v)))
    raise ValueError(ty)


def span_entry_jaeger(sp: dict) -> int:
    """one Jaeger-export span as the OTLP ScopeSpans.spans entry it came from (its tags back to attributes; span.kind and the
    scope name are OTLP fields, not attributes; otel.status_code / otel.status_description the status; logs the events; the
    references after the parent the links)"""
    refs = sp.get("references") or ()
    has_parent = any(r.get("refType") == "CHILD_OF" for r in refs)
    tags = {t.get("key"): t.get("value") for t in sp.get("tags") or ()}
    ts = str(tags.get("w3c.tracestate") or "")
    st = status_size(str(tags.get("otel.status_code") or ""), str(tags.get("otel.status_description") or ""))
    n = _fixed(has_parent, sp.get("operationName", ""), ts, 0, st)
    n += sum(kv(t["key"], _anyvalue_jaeger(t)) for t in sp.get("tags") or () if t.get("key") not in _NOT_ATTR)
    for lg in sp.get("logs") or ():
        fields = lg.get("fields") or ()
        name = next((str(f.get("value")) for f in fields if f.get("key") == "event"), "")
        n += ld((9 if lg.get("timestamp") else 0) + (ld(len(name.encode("utf-8"))) if name else 0)
                + sum(kv(f["key"], _anyvalue_jaeger(f)) for f in fields if f.get("key") != "event"))
    n += ld(18 + 10) * max(0, len(refs) - (1 if has_parent else 0))
    return ld(n)


# what the agent adds to a span it keeps in full (slobudgetprocessor stamp, releaseRoot, the client path) and the gate's stamp
KV_P = kv("sampling.p", 9)
REC_FRAMING = 4.6           # a record's share of its agent's per-service record batch (resource {service.name}, an empty scope),
                            # measured on the v12 cs-d4 runs (gate bytes against the agents' record bytes, an24 agg.framing)


def kv_reason(reason: str) -> int:
    return kv("slobudget.reason", ld(len(reason)))


def kept_sizes(t, own_ns):
    """Per shadow span (a sloeval.spans.SpanTable read with sizes), the bytes the cap gate counts when it is kept:
      full    kept in full with reason plan: its entry, sampling.p, the reason, the gate's admit_ns and, for a server span (held by
              the agent, it leaves alone), slobudget.own_us (the agent's own time: own_ns), children_seen / dropped_children when
              it has client children, root_pinned on a root, and its resource and scope framing
      record  reduced to a record (reason ckpt_record), with the admit_ns stamp and, for a server span, its share of the record
              batch's framing
      batch   the SDK batch (shadow line) a client span stays in (-1: a server span), whose framing `frame` the batch's first
              kept entry carries
    Returns (full, record, batch, frame) as numpy arrays."""
    import numpy as np
    srv, cli = t.kind == 2, t.kind == 3
    n = len(t.kind)
    nchild = np.bincount(t.pidx[cli & (t.pidx >= 0)], minlength=n)
    own_us = np.maximum(np.asarray(own_ns, dtype=np.int64), 0) // 1000
    vlv = np.ones(n, dtype=np.int64)
    for k in range(1, 10):
        vlv += own_us >= (1 << (7 * k))
    kv_own = np.array([kv("slobudget.own_us", 1 + v) for v in range(11)])[vlv]
    full = t.nbytes.astype(np.float64) + ADMIT_STAMP + KV_P + kv_reason("plan")
    full += np.where(srv, kv_own + t.frame, 0)
    full += np.where(srv & (nchild > 0), kv("slobudget.children_seen", 2) + kv("slobudget.dropped_children", 2), 0)
    full += np.where(srv & t.is_root, kv("slobudget.root_pinned", 2), 0)
    record = t.rec_nbytes.astype(np.float64) + ADMIT_STAMP + np.where(srv, REC_FRAMING, 0.0)
    batch = np.where(cli, t.line, -1)
    frame = np.where(cli, t.frame, 0)
    return full, record, batch, frame
