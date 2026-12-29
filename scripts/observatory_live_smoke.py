"""Exercise the built control portal against an isolated Mini API and Chromium.

Run with python -m scripts.observatory_live_smoke after npm run build.
Only the fixture setup writes to the private in-memory database. The browser is read-only.
"""

import argparse
import asyncio
import json
import os
import secrets
import socket
import subprocess
from pathlib import Path
from typing import cast

import httpx
import uvicorn
from fakeredis.aioredis import FakeRedis
from redis.asyncio import Redis

from api.main import create_app
from core.config import Settings
from core.database import Database
from core.redis import RedisQueue
from models import Base

WEB = Path(
    os.environ.get(
        "OBSERVATORY_WEB",
        Path(__file__).resolve().parents[2] / "Convergence" / "web" / "observatory",
    )
).resolve()

# Use the project's Node Playwright, keeping ephemeral credentials off the command line.
BROWSER = r"""
const {chromium} = require('playwright')
const assert = require('node:assert/strict')
const {port, owner, viewer, task, screenshot} = JSON.parse(require('fs').readFileSync(0, 'utf8'))
const origin = 'http://127.0.0.1:' + port + '/'

async function check() {
  const browser = await chromium.launch({headless:true})
  try {
    const page = await browser.newPage({viewport:{width:1366, height:768}})
    page.setDefaultTimeout(10000)
    const errors = []
    const paths = []
    page.on('pageerror', () => errors.push('page error'))
    page.on('response', r => { if (r.status() >= 400) errors.push(r.status()) })
    await page.route('**/*', route => {
      const req = route.request()
      const url = req.url()
      if (!url.startsWith(origin) || url.includes(owner) || url.includes(viewer)
          || req.method() !== 'GET' || url.startsWith(origin + 'lab/')) {
        errors.push('unexpected request')
        return route.abort()
      }
      paths.push(new URL(url).pathname)
      return route.continue()
    })
    const login = async key => {
      await page.getByLabel('项目 API Key').fill(key)
      await page.getByRole('button', {name:'只读连接'}).click()
      await page.locator('.ol-task').waitFor()
    }
    const disconnect = async () => {
      await page.getByText('断开', {exact:true}).click()
      assert.equal(await page.locator('.ol-project').count(), 0)
    }

    await page.goto(origin + 'observatory/')
    await login(viewer)
    await page.getByText('全局库存受限').waitFor()
    assert.ok(!paths.includes('/api/v1/workers'))
    await disconnect()
    await login(owner)
    await page.getByText('尚无注册节点').first().waitFor()
    await page.locator('.ol-task').click()
    await page.getByText(task, {exact:true}).waitFor()
    await page.getByText('无已记录的拒绝原因').waitFor()
    assert.ok(paths.includes('/api/v1/workers'))
    assert.ok(!paths.some(path => path.endsWith('/logs')))
    await page.getByText('按需读取日志').click()
    await page.getByText('暂无日志').waitFor()
    await page.locator('.ol-detail li').nth(1).waitFor()
    assert.equal(await page.locator('.ol-detail li').count(), 2)
    for (const width of [1366,1093,768,390]) {
      await page.setViewportSize({width, height:768})
      assert.ok(await page.locator('.obs-live').evaluate(el => el.scrollWidth <= el.clientWidth))
    }
    assert.equal(await page.evaluate(() => localStorage.length + sessionStorage.length), 0)
    await page.setViewportSize({width:1366,height:900})
    if (screenshot) await page.screenshot({path:screenshot})
    await disconnect()
    assert.deepEqual(errors, [])
  } finally {
    await browser.close()
  }
}

check().catch(error => {
  console.error(error.message.replaceAll(owner, '***').replaceAll(viewer, '***'))
  process.exitCode = 1
})
"""


async def prepare(client: httpx.AsyncClient, bootstrap: str) -> dict[str, str]:
    result = await client.post(
        "/api/v1/bootstrap",
        json={
            "user": {
                "username": "live-owner",
                "email": "owner@example.invalid",
                "password": secrets.token_urlsafe(28),
            },
            "project": {"name": "Isolated SQLite", "slug": "isolated-sqlite"},
        },
        headers={"X-Bootstrap-Token": bootstrap},
    )
    result.raise_for_status()
    owner = result.json()["api_key"]["api_key"]
    project = "/api/v1/projects/" + result.json()["project"]["id"]
    client.headers["X-API-Key"] = owner
    user = await client.post(
        "/api/v1/users",
        json={
            "username": "live-viewer",
            "email": "viewer@example.invalid",
            "password": secrets.token_urlsafe(28),
        },
    )
    user.raise_for_status()
    uid = user.json()["id"]
    role = await client.post(project + "/members", json={"user_id": uid, "role": "viewer"})
    role.raise_for_status()
    viewer = await client.post(project + "/api-keys", json={"name": "read", "user_id": uid})
    viewer.raise_for_status()

    # A fixture-only digest. No worker, image pull or external registry is involved.
    digest = "sha256:" + "a" * 64
    rule = {
        "action": "allow",
        "registry": "docker.io",
        "repository_glob": "library/python",
        "digest": digest,
    }
    policy = await client.put(project + "/image-policy", json={"rules": [rule]})
    policy.raise_for_status()
    task = await client.post(
        "/api/v1/tasks",
        json={"image": "python@" + digest, "command": ["echo", "test"], "runtime_type": "fake"},
    )
    task.raise_for_status()
    assert task.json()["status"] == "queued"
    return {"owner": owner, "viewer": viewer.json()["api_key"], "task": task.json()["id"]}


def checked_output(screenshot: Path | None) -> str | None:
    if not (WEB / "dist" / "index.html").is_file():
        raise SystemExit("Run npm run build in web/observatory first.")
    if screenshot and (screenshot.exists() or screenshot.suffix.lower() != ".png"):
        raise SystemExit("Choose an unused .png path.")
    return str(screenshot.resolve()) if screenshot else None


async def main(screenshot: str | None) -> None:
    os.environ["MINI_OBSERVATORY_ENABLED"] = "1"
    os.environ["MINI_OBSERVATORY_DIST"] = str(WEB / "dist")
    db = Database("sqlite+aiosqlite:///:memory:")
    async with db.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    queue = RedisQueue("redis://unused.invalid/0", log_stream_maxlen=100)
    await queue.client.aclose()
    queue.client = cast(Redis, FakeRedis(decode_responses=True))
    bootstrap = secrets.token_urlsafe(32)
    settings = Settings(
        database_url=str(db.engine.url),
        redis_url="redis://unused.invalid/0",
        control_plane_enabled=False,
        legacy_anonymous_enabled=False,
        bootstrap_enabled=True,
        bootstrap_token=bootstrap,
        api_key_pepper=secrets.token_urlsafe(32),
    )
    app = create_app(settings=settings, database=db, queue=queue, start_control_plane=False)
    # Build private fixtures through the actual ASGI routes before binding the HTTP socket.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        inputs = await prepare(client, bootstrap)
    settings.bootstrap_enabled = False
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        config = uvicorn.Config(
            app, host="127.0.0.1", port=port, log_level="critical", access_log=False
        )
        server = uvicorn.Server(config)
        run = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(15):
                while not server.started:
                    if run.done():
                        raise RuntimeError("Isolated API did not start")
                    await asyncio.sleep(0.1)
            payload = dict(inputs, port=port, screenshot=screenshot)
            await asyncio.to_thread(
                subprocess.run,
                ["node", "-e", BROWSER],
                input=json.dumps(payload),
                text=True,
                cwd=WEB,
                timeout=75,
                check=True,
            )
            print("PASS: isolated Mini API, viewer/owner, queued task, timeline, logs and logout")
        finally:
            server.should_exit = True
            await run


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--screenshot", type=Path)
    asyncio.run(main(checked_output(parser.parse_args().screenshot)))
