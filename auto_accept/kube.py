"""Small in-cluster client for named objects. All writes use resourceVersion."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import ssl
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import build_opener, HTTPSHandler, ProxyHandler, Request
import uuid


class Conflict(Exception):
    pass


class LeaseLost(Exception):
    pass


class Kubernetes:
    def __init__(self):
        self.name = os.environ["RESOURCE_NAME"]
        ns = quote(os.environ["POD_NAMESPACE"], safe="")
        self.paths = {"cm": f"/api/v1/namespaces/{ns}/configmaps/",
                      "lease": f"/apis/coordination.k8s.io/v1/namespaces/{ns}/leases/"}
        base = Path("/var/run/secrets/kubernetes.io/serviceaccount")
        self.token = base / "token"
        self.opener = build_opener(ProxyHandler({}), HTTPSHandler(
            context=ssl.create_default_context(cafile=str(base / "ca.crt"))))
        self.identity = str(uuid.uuid4())
        self.observed = {}

    def _request(self, kind, suffix, obj):
        url = "https://kubernetes.default.svc" + self.paths[kind] + self.name + "-" + suffix
        req = Request(url, method="GET" if obj is None else "PUT",
                      data=None if obj is None else json.dumps(obj).encode(),
                      headers={"Content-Type": "application/json",
                               "Authorization": "Bearer " + self.token.read_text().strip()})
        try:
            with self.opener.open(req, timeout=4) as res:
                return json.load(res)
        except HTTPError as exc:
            if exc.code == 409:
                raise Conflict from None
            raise

    async def request(self, kind, suffix, obj=None):
        return await asyncio.to_thread(self._request, kind, suffix, obj)

    async def state(self, suffix="state"):
        cm = await self.request("cm", suffix)
        return json.loads(cm.get("data", {}).get("state.json", "{}"))

    async def change(self, edit, suffix="state"):
        for _ in range(16):
            cm = await self.request("cm", suffix)
            state = json.loads(cm.get("data", {}).get("state.json", "{}"))
            if not edit(state):
                return state
            encoded = json.dumps(state, separators=(",", ":"), sort_keys=True)
            if len(encoded) > 850000:
                raise ValueError("coordination state exceeds configured capacity")
            cm["data"] = {"state.json": encoded}
            try:
                await self.request("cm", suffix, cm)
                return state
            except Conflict:
                await asyncio.sleep(0.05)
        raise Conflict

    async def acquire(self, suffix):
        obj = await self.request("lease", suffix)
        spec = obj.get("spec") or {}
        holder = spec.get("holderIdentity")
        rv = obj["metadata"]["resourceVersion"]
        now = time.monotonic()
        if holder:
            seen_rv, seen_at = self.observed.setdefault(suffix, (rv, now))
            if rv != seen_rv:
                self.observed[suffix] = (rv, now)
                return None
            if now - seen_at < max(45, spec.get("leaseDurationSeconds", 45)):
                return None
        timestamp = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        obj["spec"] = {"holderIdentity": self.identity, "leaseDurationSeconds": 45,
                       "acquireTime": timestamp, "renewTime": timestamp}
        try:
            await self.request("lease", suffix, obj)
        except Conflict:
            return None
        return Lease(self, suffix, now)


class Lease:
    def __init__(self, kube, suffix, since):
        self.kube = kube
        self.suffix = suffix
        self.deadline = since + 23

    def check(self):
        if time.monotonic() >= self.deadline:
            raise LeaseLost

    async def update(self, release=False):
        obj = await self.kube.request("lease", self.suffix)
        if obj["spec"].get("holderIdentity") != self.kube.identity:
            raise LeaseLost
        if release:
            obj["spec"]["holderIdentity"] = ""
        else:
            obj["spec"]["renewTime"] = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        await self.kube.request("lease", self.suffix, obj)

    @asynccontextmanager
    async def held(self):
        owner = asyncio.current_task()

        async def renew():
            try:
                while True:
                    await asyncio.sleep(7)
                    self.check()
                    start = time.monotonic()
                    await self.update()
                    self.deadline = start + 23
            except Exception:
                self.deadline = 0
                owner.cancel()

        renewal = asyncio.create_task(renew())
        try:
            yield self
        finally:
            renewal.cancel()
            await asyncio.gather(renewal, return_exceptions=True)
            # On cancellation the TTL also covers ambiguous in-flight requests.
            if not owner.cancelling():
                await self.update(release=True)
