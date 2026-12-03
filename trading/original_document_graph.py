"""Closed document identities for native observation and isolated offline replay.

This module neither invokes native services nor grants persistence/account authority.
Native execution uses ``assert_native_effect``; only an external recorded replay
leaf may use ``apply_external_effect``.  The two operations must not be combined.
"""
from __future__ import annotations

import json
import math
import os
import re
import sys
import threading
import time
from types import ModuleType, TracebackType

__all__ = ["NativeDocumentPool", "ReplayDocumentPool", "validate_document_snapshot"]

_KINDS = frozenset({"host", "state", "exchange", "shutdown_event", "callable",
                    "context", "exception", "traceback", "services", "secret",
                    "exception_type"})
_ROLE = re.compile(r"[A-Za-z][A-Za-z0-9_.:#-]{0,95}\Z")
_DOC_ID = re.compile(r"d[0-9]{8}\Z")
_NATIVE_ID = re.compile(r"n[0-9]{8}\Z")
_TYPES = frozenset({"dict", "list", "tuple", "trade_recovery_order"})
_TYPE_MRO = type.__dict__["__mro__"]


def _trade_class():
    module = sys.modules.get("bot_utils.futures_order")
    if type(module) is not ModuleType:
        return None
    value = module.__dict__.get("_TradeRecoveryOrder")
    if type(value) is type and value.__bases__ == (dict,):
        return value
    return None


def _document_type(value):
    typ = type(value)
    if typ is dict:
        return "dict"
    if typ is list:
        return "list"
    if typ is tuple:
        return "tuple"
    known = _trade_class()
    if known is not None and typ is known:
        return "trade_recovery_order"
    raise ValueError("unsupported native document type")


def _primitive(value):
    typ = type(value)
    if value is None or typ is bool:
        return True
    if typ is int:
        if not -(2 ** 63) <= value < 2 ** 63:
            raise ValueError("document integer outside int64")
        return True
    if typ is float:
        if not math.isfinite(value):
            raise ValueError("nonfinite document number")
        return True
    if typ is str:
        return True
    return False


def _same_primitive(left, right):
    # JSON retains int/float/bool distinctions; negative zero is evidence too.
    if type(left) is not type(right):
        return False
    if type(left) is float:
        return left.hex() == right.hex()
    return left == right


def _descriptor(value):
    if type(value) is not dict or set(value) != {"native_ref", "kind", "role"}:
        raise ValueError("invalid native reference descriptor")
    if (type(value["native_ref"]) is not str
            or not _NATIVE_ID.fullmatch(value["native_ref"])
            or value["native_ref"] == "n00000000"
            or type(value["kind"]) is not str or value["kind"] not in _KINDS
            or type(value["role"]) is not str or not _ROLE.fullmatch(value["role"])):
        raise ValueError("invalid native reference binding")
    return value["native_ref"], value["kind"], value["role"]


def _check_native(value, kind):
    if _primitive(value):
        raise ValueError("primitive values cannot be native references")
    if kind == "secret":
        mro = _TYPE_MRO.__get__(type(value))
        scalar_or_container = (str, bytes, bytearray, int, float, bool, type(None),
                               dict, list, tuple, set, frozenset)
        if any(base is forbidden for base in mro for forbidden in scalar_or_container):
            raise ValueError("secret reference requires opaque marker")
    if kind == "exception":
        # isinstance can consult an object's __class__; ordinary class lookup
        # and equality can invoke a foreign metaclass. Read the real MRO using
        # type's built-in descriptor and compare class identities only.
        mro = _TYPE_MRO.__get__(type(value))
        if not any(base is BaseException for base in mro):
            raise ValueError("exception reference requires exception")
    if kind == "exception_type":
        try:
            mro = _TYPE_MRO.__get__(value)
        except TypeError:
            raise ValueError("exception type reference requires exception class") from None
        if not any(base is BaseException for base in mro):
            raise ValueError("exception type reference requires exception class")
    if kind == "traceback" and type(value) is not TracebackType:
        raise ValueError("traceback reference requires traceback")
    if kind == "callable" and not callable(value):
        raise ValueError("callable reference requires callable")


class _Budget:
    def __init__(self, max_objects, max_nodes, max_bytes, max_depth, deadline_seconds):
        for value, ceiling in ((max_objects, 4096), (max_nodes, 200000),
                               (max_bytes, 32 * 1024 * 1024), (max_depth, 64)):
            if type(value) is not int or not 1 <= value <= ceiling:
                raise ValueError("invalid document pool limit")
        if (type(deadline_seconds) not in (int, float)
                or not math.isfinite(deadline_seconds) or not 0 < deadline_seconds <= 5):
            raise ValueError("invalid document pool deadline")
        self.max_objects, self.max_nodes = max_objects, max_nodes
        self.max_bytes, self.max_depth = max_bytes, max_depth
        self.objects = self.nodes = self.bytes = 0
        self.remaining = float(deadline_seconds)
        self.started = None
        self.owner = os.getpid(), threading.get_ident()

    def check(self):
        if self.owner != (os.getpid(), threading.get_ident()):
            raise ValueError("document pool belongs to another process or thread")
        if self.started is not None and time.monotonic() - self.started >= self.remaining:
            raise ValueError("document pool deadline exhausted")

    def node(self):
        self.check()
        self.nodes += 1
        if self.nodes > self.max_nodes:
            raise ValueError("document pool node budget exhausted")

    def size(self, count):
        self.check()
        self.bytes += count
        if self.bytes > self.max_bytes:
            raise ValueError("document pool byte budget exhausted")

    def object(self):
        self.check()
        self.objects += 1
        if self.objects > self.max_objects:
            raise ValueError("document pool object budget exhausted")

    def __enter__(self):
        self.check()
        if self.started is not None:
            raise ValueError("document pool operation is reentrant")
        self.started = time.monotonic()
        self.check()

    def __exit__(self, *ignored):
        self.remaining -= time.monotonic() - self.started
        self.started = None


def _preflight(value, budget):
    # Bound exact plain JSON before encoding, copying, or allocating documents.
    active = set()
    stack = [(iter((value,)), 0, None)]
    while stack:
        items, depth, parent_id = stack[-1]
        try:
            item = next(items)
        except StopIteration:
            stack.pop()
            if parent_id is not None:
                active.remove(parent_id)
            continue
        budget.node()
        if depth > 16:
            raise ValueError("wire graph nesting limit exceeded")
        if _primitive(item):
            if type(item) is str:
                budget.size(2 + len(item) * 6)
            else:
                budget.size(24)
            continue
        typ = type(item)
        if typ not in (dict, list):
            raise ValueError("wire graph must be exact plain JSON")
        if id(item) in active:
            raise ValueError("wire graph cycle")
        if len(item) > budget.max_nodes - budget.nodes:
            raise ValueError("wire graph container exceeds remaining node budget")
        active.add(id(item))
        budget.size(2 + len(item) * 2)
        if typ is dict:
            def children(mapping):
                for key, child in mapping.items():
                    if type(key) is not str:
                        raise ValueError("wire graph key must be string")
                    budget.size(2 + len(key) * 6)
                    yield child
            children_iter = children(item)
        else:
            children_iter = iter(item)
        stack.append((children_iter, depth + 1, id(item)))
    # UTF-8/escaping overhead is charged exactly, after the bounded walk.
    wire = json.dumps(value, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    budget.size(len(wire))
    return wire


def _validate_structure(value, budget):
    # The only structural grammar, shared by the pure validator and replay.
    # Parse an already bounded encoding to isolate every mutable wire container.
    snapshot = json.loads(_preflight(value, budget))
    budget.check()
    if (type(snapshot) is not dict or set(snapshot) != {"schema", "root", "documents", "native_refs"}
            or type(snapshot["schema"]) is not int or snapshot["schema"] != 1
            or type(snapshot["documents"]) is not list or type(snapshot["native_refs"]) is not list):
        raise ValueError("invalid document graph envelope")
    if len(snapshot["documents"]) + len(snapshot["native_refs"]) > budget.max_objects:
        raise ValueError("graph object limit exceeded")
    nodes, native, current_roles = {}, {}, set()
    for node in snapshot["documents"]:
        budget.check()
        if type(node) is not dict or set(node) != {"id", "type", "items"}:
            raise ValueError("invalid document node")
        did, typ = node["id"], node["type"]
        if (type(did) is not str or not _DOC_ID.fullmatch(did) or did == "d00000000"
                or did in nodes or type(typ) is not str or typ not in _TYPES
                or type(node["items"]) is not list):
            raise ValueError("invalid document identity or type")
        if typ in ("dict", "trade_recovery_order"):
            keys = set()
            for pair in node["items"]:
                if type(pair) is not list or len(pair) != 2 or type(pair[0]) is not str or pair[0] in keys:
                    raise ValueError("invalid or duplicate document key")
                keys.add(pair[0])
        nodes[did] = node
    for descriptor in snapshot["native_refs"]:
        nid, kind, role = _descriptor(descriptor)
        key = kind, role
        if nid in native or key in current_roles:
            raise ValueError("duplicate native reference")
        native[nid] = descriptor
        current_roles.add(key)

    seen, active, order, native_order, used_native = set(), set(), [], [], set()

    def walk(token, depth):
        budget.node()
        if depth > budget.max_depth:
            raise ValueError("document graph depth exceeded")
        if _primitive(token):
            return
        if type(token) is not dict:
            raise ValueError("invalid document token")
        if set(token) == {"document"}:
            did = token["document"]
            if type(did) is not str or did not in nodes:
                raise ValueError("unbound document alias")
            if did in active:
                raise ValueError("document graph cycle")
            first = did not in seen
            seen.add(did)
            active.add(did)
            if first:
                order.append(did)
            node = nodes[did]
            children = (pair[1] for pair in node["items"]) if node["type"] in ("dict", "trade_recovery_order") else iter(node["items"])
            for child in children:
                walk(child, depth + 1)
            active.remove(did)
            return
        nid, kind, role = _descriptor(token)
        if nid not in native or token != native[nid]:
            raise ValueError("foreign native reference token")
        if nid not in used_native:
            used_native.add(nid)
            native_order.append(nid)

    walk(snapshot["root"], 0)
    if order != list(nodes) or native_order != list(native):
        raise ValueError("unreachable or reordered graph manifest")
    budget.check()
    return snapshot, nodes, native


def validate_document_snapshot(value, *, max_objects=4096, max_nodes=200000,
                               max_bytes=32 * 1024 * 1024, max_depth=64,
                               deadline_seconds=5):
    """Return a bounded deep-fresh snapshot after pure structural validation.

    Native references are descriptors only: no imports, real bindings, service
    lookups, or fabricated exception/traceback objects are required. This checks
    the wire grammar, not source authenticity or previous-step identities.
    """
    budget = _Budget(max_objects, max_nodes, max_bytes, max_depth, deadline_seconds)
    with budget:
        snapshot, _, _ = _validate_structure(value, budget)
        return snapshot


class NativeDocumentPool:
    """Observe exact native documents without mutating or replacing them.

    Limits are cumulative across this pool/root. The deadline counts only time
    inside pool operations, excluding native execution between observations.
    """
    def __init__(self, *, max_objects=4096, max_nodes=200000,
                 max_bytes=32 * 1024 * 1024, max_depth=64, deadline_seconds=5):
        self._budget = _Budget(max_objects, max_nodes, max_bytes, max_depth, deadline_seconds)
        self._documents = {}
        self._natives = {}
        self._roles = {}

    def register_native(self, value, *, kind, role):
        with self._budget:
            descriptor = {"native_ref": "n00000001", "kind": kind, "role": role}
            _descriptor(descriptor)
            _check_native(value, kind)
            previous = self._natives.get(id(value))
            if previous is not None:
                if previous[0] is not value or previous[1]["kind"] != kind or previous[1]["role"] != role:
                    raise ValueError("native object binding changed")
                return dict(previous[1])
            if (kind, role) in self._roles or id(value) in self._documents:
                raise ValueError("native role or document already bound")
            self._budget.object()
            descriptor["native_ref"] = f"n{len(self._natives) + 1:08d}"
            self._natives[id(value)] = (value, descriptor)
            self._roles[kind, role] = value
            return dict(descriptor)

    def snapshot(self, value):
        with self._budget:
            documents, native_refs = [], []
            active, seen, native_seen = set(), set(), set()

            def walk(item, depth):
                self._budget.node()
                if depth > self._budget.max_depth:
                    raise ValueError("native document depth exceeded")
                if _primitive(item):
                    if type(item) is str:
                        self._budget.size(len(item))
                    return item
                native = self._natives.get(id(item))
                if native is not None:
                    if native[0] is not item:
                        raise ValueError("native identity binding changed")
                    descriptor = native[1]
                    if id(item) not in native_seen:
                        native_seen.add(id(item))
                        native_refs.append(dict(descriptor))
                    return dict(descriptor)
                typ = _document_type(item)
                if id(item) in active:
                    raise ValueError("native document cycle")
                binding = self._documents.get(id(item))
                if binding is None:
                    self._budget.object()
                    binding = (item, f"d{len(self._documents) + 1:08d}", typ)
                    self._documents[id(item)] = binding
                elif binding[0] is not item or binding[2] != typ:
                    raise ValueError("native document identity or type changed")
                token = {"document": binding[1]}
                if id(item) in seen:
                    # Repeated aliases still participate in depth/work limits.
                    active.add(id(item))
                    children = dict.values(item) if typ in ("dict", "trade_recovery_order") else iter(item)
                    for child in children:
                        walk(child, depth + 1)
                    active.remove(id(item))
                    return token
                seen.add(id(item))
                active.add(id(item))
                node = {"id": binding[1], "type": typ, "items": []}
                documents.append(node)
                if typ in ("dict", "trade_recovery_order"):
                    # Exact known classes only; invoke dict primitives, not hooks.
                    for key, child in dict.items(item):
                        if type(key) is not str:
                            raise ValueError("native document keys must be strings")
                        self._budget.size(len(key))
                        node["items"].append([key, walk(child, depth + 1)])
                else:
                    for child in item:
                        node["items"].append(walk(child, depth + 1))
                active.remove(id(item))
                return token

            root = walk(value, 0)
            result = {"schema": 1, "root": root, "documents": documents, "native_refs": native_refs}
            _preflight(result, self._budget)
            return result


class ReplayDocumentPool:
    """Bind snapshots to isolated replay objects with explicit native roles.

    ``native_refs`` maps ``(kind, role)`` to an explicitly supplied object.
    ``materialize`` creates missing documents but never changes bound ones.
    """
    def __init__(self, *, native_refs=None, max_objects=4096, max_nodes=200000,
                 max_bytes=32 * 1024 * 1024, max_depth=64, deadline_seconds=5):
        self._budget = _Budget(max_objects, max_nodes, max_bytes, max_depth, deadline_seconds)
        if native_refs is None:
            native_refs = {}
        if type(native_refs) is not dict or len(native_refs) > max_objects:
            raise ValueError("invalid explicit native reference map")
        self._explicit = {}
        self._native_ids = {}
        self._role_ids = {}
        self._documents = {}
        self._object_ids = {}
        self._types = {}
        for key, value in native_refs.items():
            if type(key) is not tuple or len(key) != 2:
                raise ValueError("native map key must be kind and role")
            self.bind_native(value, kind=key[0], role=key[1])

    def bind_native(self, value, *, kind, role):
        """Bind an explicitly supplied native object, never resolve a role.

        Late callbacks/services may arise during actual helper execution. This
        only registers their proven identity; a wire NID is bound later when
        a validated snapshot actually references the role.
        """
        with self._budget:
            _descriptor({"native_ref": "n00000001", "kind": kind, "role": role})
            _check_native(value, kind)
            key = kind, role
            if key in self._explicit:
                if self._explicit[key] is value:
                    return None
                raise ValueError("explicit native role cannot rebind")
            if id(value) in self._object_ids:
                raise ValueError("bound document cannot become native reference")
            if any(value is bound for bound in self._explicit.values()):
                raise ValueError("explicit native object has multiple roles")
            self._budget.object()
            self._explicit[key] = value
            return None

    def _validate(self, snapshot):
        snapshot, nodes, native = _validate_structure(snapshot, self._budget)
        for did, node in nodes.items():
            if did in self._types and self._types[did] != node["type"]:
                raise ValueError("document type mutation")
            if node["type"] == "trade_recovery_order" and _trade_class() is None:
                raise ValueError("known trade recovery class is not loaded")
        for nid, descriptor in native.items():
            key = descriptor["kind"], descriptor["role"]
            if key not in self._explicit:
                raise ValueError("unbound native reference")
            if (nid in self._native_ids and self._native_ids[nid] != key
                    or key in self._role_ids and self._role_ids[key] != nid):
                raise ValueError("native reference binding changed")
        for did in nodes:
            if did not in self._documents:
                self._budget.object()
        return snapshot, nodes, native

    def _commit_refs(self, native):
        for nid, descriptor in native.items():
            key = descriptor["kind"], descriptor["role"]
            self._native_ids[nid] = key
            self._role_ids[key] = nid

    def _bind(self, did, value, typ, pending):
        previous = self._documents.get(did)
        if did in self._documents and previous is not value:
            raise ValueError("document alias identity changed")
        if did in pending and pending[did] is not value:
            raise ValueError("repeated document alias identity changed")
        other = self._object_ids.get(id(value))
        if other is not None and other != did:
            raise ValueError("distinct documents collapsed to same object")
        for other_did, other_value in pending.items():
            if other_did != did and other_value is value:
                raise ValueError("distinct pending documents collapsed")
        if any(value is obj for obj in self._explicit.values()):
            raise ValueError("document aliases explicit native reference")
        if _document_type(value) != typ:
            raise ValueError("native document type mismatch")
        pending[did] = value

    def _assert(self, snapshot, nodes, native, value, pending=None):
        pending = {} if pending is None else pending
        visited = set()

        def walk(token, actual):
            self._budget.node()
            if _primitive(token):
                if not _primitive(actual) or not _same_primitive(token, actual):
                    raise ValueError("native primitive effect mismatch")
                return
            if "native_ref" in token:
                key = token["kind"], token["role"]
                if actual is not self._explicit[key]:
                    raise ValueError("native reference identity mismatch")
                return
            did = token["document"]
            node = nodes[did]
            self._bind(did, actual, node["type"], pending)
            if did in visited:
                return
            visited.add(did)
            if node["type"] in ("dict", "trade_recovery_order"):
                if list(dict.keys(actual)) != [pair[0] for pair in node["items"]]:
                    raise ValueError("native document keys or order mismatch")
                for key, child in node["items"]:
                    walk(child, dict.__getitem__(actual, key))
            else:
                if len(actual) != len(node["items"]):
                    raise ValueError("native document length mismatch")
                for child, item in zip(node["items"], actual):
                    walk(child, item)

        walk(snapshot["root"], value)
        return pending

    def _commit_documents(self, nodes, pending):
        for did, value in pending.items():
            self._documents[did] = value
            self._types[did] = nodes[did]["type"]
            self._object_ids[id(value)] = did

    def assert_native_effect(self, snapshot, value):
        """Compare/bind native results and mutations; never apply an effect."""
        with self._budget:
            snapshot, nodes, native = self._validate(snapshot)
            pending = self._assert(snapshot, nodes, native, value)
            self._budget.check()
            self._commit_refs(native)
            self._commit_documents(nodes, pending)

    def _construct(self, snapshot, nodes, *, external):
        built, new = {}, {}

        def token_value(token):
            self._budget.node()
            if _primitive(token):
                return token
            if "native_ref" in token:
                return self._explicit[token["kind"], token["role"]]
            return construct(token["document"])

        def construct(did):
            if did in built:
                return built[did]
            node = nodes[did]
            typ = node["type"]
            exists = did in self._documents
            value = self._documents.get(did)
            if typ == "tuple":
                children = tuple(token_value(child) for child in node["items"])
                if exists:
                    if len(value) != len(children) or any(
                            not (_same_primitive(a, b) if _primitive(a) and _primitive(b) else a is b)
                            for a, b in zip(value, children)):
                        raise ValueError("immutable tuple effect mismatch")
                else:
                    value = children
            elif not exists:
                value = [] if typ == "list" else ({} if typ == "dict" else dict.__new__(_trade_class()))
            built[did] = value
            if not exists:
                new[did] = value
            return value

        # Allocate all objects first. Tuple reconstruction recursively follows
        # the already cycle-checked graph and preserves child identities.
        for did in nodes:
            construct(did)
        staged = {}
        for did, node in nodes.items():
            if node["type"] in ("dict", "trade_recovery_order"):
                staged[did] = [(key, token_value(child)) for key, child in node["items"]]
            elif node["type"] == "list":
                staged[did] = [token_value(child) for child in node["items"]]
        # Bound existing nodes are observation-only under materialize.
        for did, node in nodes.items():
            if did in new or external or node["type"] == "tuple":
                continue
            value = built[did]
            expected = staged[did]
            actual = list(dict.items(value)) if node["type"] in ("dict", "trade_recovery_order") else list(value)
            if len(actual) != len(expected):
                raise ValueError("bound document requires explicit external effect")
            if node["type"] in ("dict", "trade_recovery_order"):
                pairs = [(a[1], b[1]) for a, b in zip(actual, expected)]
                if [a[0] for a in actual] != [b[0] for b in expected]:
                    raise ValueError("bound document keys changed")
            else:
                pairs = zip(actual, expected)
            for a, b in pairs:
                if not (_same_primitive(a, b) if _primitive(a) and _primitive(b) else a is b):
                    raise ValueError("bound document requires explicit external effect")
        pending = {}
        for did, value in built.items():
            self._bind(did, value, nodes[did]["type"], pending)
        result = token_value(snapshot["root"])
        self._budget.check()
        # No graph validation or tuple checks remain after the first mutation.
        for did, contents in staged.items():
            if did not in new and not external:
                continue
            value = built[did]
            if nodes[did]["type"] in ("dict", "trade_recovery_order"):
                dict.clear(value)
                for key, item in contents:
                    dict.__setitem__(value, key, item)
            else:
                value[:] = contents
        return result, pending

    def materialize(self, snapshot):
        """Create missing replay documents; existing identities must match."""
        with self._budget:
            snapshot, nodes, native = self._validate(snapshot)
            value, pending = self._construct(snapshot, nodes, external=False)
            self._commit_refs(native)
            self._commit_documents(nodes, pending)
            return value

    def apply_external_effect(self, snapshot):
        """Apply only an external leaf's recorded effect, preserving identities."""
        with self._budget:
            snapshot, nodes, native = self._validate(snapshot)
            value, pending = self._construct(snapshot, nodes, external=True)
            self._commit_refs(native)
            self._commit_documents(nodes, pending)
            return value
