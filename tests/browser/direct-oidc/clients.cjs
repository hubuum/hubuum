// Exercise the tagged CLI and standalone frontend without a real provider account.
const { randomBytes } = require('node:crypto');
const { once } = require('node:events');
const { spawn, execFileSync } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const { setTimeout: sleep } = require('node:timers/promises');
const { withCluster, check, root, freePort } = require('./fixture.cjs');
const { scenario, withBrowser, results, fail } = require('./browsers.cjs');
const { Simulation, options, subject } = require('./simulation.cjs');
const cli = path.join(root, 'cli/target/debug/hubuum-cli');
const standalone = path.join(root, 'frontend/.next/standalone');
const appOrigin = 'https://console.hubuum.test';
const random = () => randomBytes(32).toString('hex');

async function stop(child) {
  if (!child?.pid || child.exitCode !== null || child.signalCode !== null) return;
  const done = once(child, 'close');
  child.kill('SIGTERM');
  const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
  await done;
  clearTimeout(timer);
}
async function approve(page, first, sim, row) {
  check(first.status === 303 && !sim.error, 'provider reply');
  await page.getByRole('heading', { name: 'Approve this request?' }).waitFor();
  await page.getByRole('button', { name: 'Approve' }).click();
  row.approved = true;
}
function samePrincipal(f, principal) {
  check(principal?.name === subject && principal.identity_scope === f.name, 'incorrect signed-in principal');
  f.userId ??= principal.principal_id;
  check(f.userId && f.userId === principal.principal_id, 'principal changed between clients');
}

async function commandLine(browser, sim, terminal) {
  const f = sim.f;
  const folder = fs.mkdtempSync(path.join(f.client.dir, 'cli-'));
  const config = path.join(folder, 'test.toml');
  const launcher = path.join(folder, process.platform === 'darwin' ? 'open' : 'xdg-open');
  const capture = path.join(folder, 'opened');
  fs.writeFileSync(launcher, '#!/bin/sh\n[ "$#" -eq 1 ] || exit 2\nprintf "%s" "$1" > "$HOME/opened"\n', {
    mode: 0o700,
  });
  fs.writeFileSync(
    config,
    [
      '[server]',
      'hostname = "127.0.0.1"',
      'port = ' + f.client.backend,
      'protocol = "http"',
      'session_storage = "file"',
      'auth_provider = "' + f.provider + '"',
      'browser_origin = "' + f.origin + '"',
      '[self_update]',
      'enabled = false',
      'check_on_startup = false',
      '[extensions]',
      'system_roots = []',
      'user_roots = []',
      '[completion]',
      'disable_api_related = true',
    ].join('\n'),
    { mode: 0o600 },
  );
  const env = { HOME: folder, HUBUUM_CLI_PROFILE_DIR: folder, PATH: folder, LC_ALL: 'C' };
  const args = ['--config', config, ...(terminal ? [] : ['--no-browser']), 'whoami', '--output', 'json'];
  const python = execFileSync('which', ['python3'], { encoding: 'utf8' }).trim();
  const tty =
    'import os,pty,sys\nm,s=pty.openpty()\nos.set_inheritable(m,True)\nos.dup2(s,0)\nos.execv(sys.argv[1],sys.argv[1:])';
  const child = spawn(terminal ? python : cli, terminal ? ['-I', '-S', '-c', tty, cli, ...args] : args, {
    cwd: folder,
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 45000,
  });
  const complete = once(child, 'close');
  let err = '',
    out = '';
  child.stderr.on('data', (c) => {
    err += c;
  });
  child.stdout.on('data', (c) => {
    out += c;
  });
  try {
    await scenario(f, browser, 'chromium', {
      flow: terminal ? 'cli-local' : 'cli-no-browser',
      start: async () => {
        for (let i = 0; i < 160; i++) {
          const match = err.match(/Open (\S+)\s+Verification code: (\S+)/);
          if (match) return { next: { verification_uri: match[1], user_code: match[2] } };
          if (child.exitCode !== null) break;
          await sleep(80);
        }
        const hints = err.match(
          /\b(?:[45]\d\d|provider_unavailable|interactive_login_required|invalid_configuration|invalid_request)\b/g,
        );
        check(false, 'missing CLI code, exit ' + child.exitCode + ' ' + (hints || []).join(' '));
      },
      reply: (fields) => sim.issue(fields, terminal ? 'first-poll' : 'repeat-poll'),
      after: async ({ page, first, row }) => {
        await approve(page, first, sim, row);
        const [exit] = await complete;
        check(exit === 0, 'whoami failed ' + exit);
        check(!/hai1\.|hcv1\.|hca1\./.test(out + err), 'unexpected proof in CLI output');
        check(
          terminal
            ? fs.readFileSync(capture, 'utf8') === f.origin + '/api/v1/auth/interactions/browser'
            : !fs.existsSync(capture),
          'unexpected browser launch arguments',
        );
        samePrincipal(f, JSON.parse(out).principal);
        execFileSync(cli, ['--config', config, 'auth', 'logout', '--output', 'json'], {
          env,
          cwd: folder,
          stdio: 'pipe',
          timeout: 12000,
        });
        row.completion = 'whoami and logout';
      },
    });
  } finally {
    await stop(child);
  }
}

async function web(browser, sim) {
  const f = sim.f;
  let app;
  await scenario(f, browser, 'chromium', {
    flow: 'frontend',
    start: async (ctx, page, row) => {
      app = await ctx.newPage();
      app.setDefaultTimeout(12000);
      app.on('response', (r) => {
        if (r.status() >= 400 && r.url().includes('/auth/')) row.bffStatus = r.status();
      });
      await app.goto(appOrigin + '/login?next=%2Fhealthz');
      await app.getByLabel('Authentication provider').selectOption(f.provider);
      await app.getByRole('button', { name: 'Continue with ' + f.name }).click();
      const link = app.getByRole('link', { name: 'Open authentication page' });
      const verification_uri = await link.getAttribute('href');
      const user_code = await app.locator('section[aria-label="Browser authentication"] code').innerText();
      return { next: { verification_uri, user_code } };
    },
    reply: (fields) => sim.issue(fields, 'repeat-bff'),
    after: async ({ page, ctx, first, row }) => {
      await approve(page, first, sim, row);
      const health = appOrigin + '/healthz';
      await app.waitForURL(health, { timeout: 18000 });
      const sid = (await ctx.cookies(appOrigin)).find((c) => c.name === 'hubuum.sid');
      check(sid?.secure && sid.httpOnly && sid.sameSite === 'Lax', 'frontend session cookie');
      const me = await app.evaluate(async () => {
        const account = await fetch('/_hubuum-bff/hubuum/api/v1/iam/me');
        const principal = (await account.json()).principal;
        const logout = await fetch('/_hubuum-bff/auth/logout', { method: 'POST' });
        const later = await fetch('/_hubuum-bff/auth/session');
        return {
          principal,
          logout: logout.status,
          later: later.status,
          clean: ![...Object.keys(localStorage), ...Object.keys(sessionStorage)].some((k) =>
            /token|interaction|nonce/i.test(k),
          ),
        };
      });
      samePrincipal(f, me.principal);
      check(me.clean && me.logout === 200 && me.later === 401, 'frontend session cleanup');
      delete row.bffStatus;
      row.postLogout = me.later;
      row.completion = 'original tab returned, session checked, logout confirmed';
    },
  });
}

async function withFrontend(f, run) {
  const { client } = f;
  const port = await freePort();
  const password = random();
  const conf = path.join(client.dir, 'valkey.conf');
  fs.writeFileSync(
    conf,
    ['bind 127.0.0.1', 'port ' + port, 'save ""', 'appendonly no', 'requirepass ' + password].join('\n'),
    { mode: 0o600 },
  );
  const valkey = spawn(process.env.VALKEY_SERVER || 'valkey-server', [conf], {
    cwd: client.dir,
    stdio: 'ignore',
    env: { PATH: process.env.PATH, HOME: client.dir },
  });
  let next;
  try {
    client.port = await freePort();
    next = spawn(process.execPath, ['server.js'], {
      cwd: standalone,
      stdio: 'ignore',
      env: {
        PATH: process.env.PATH,
        NODE_ENV: 'production',
        NEXT_TELEMETRY_DISABLED: '1',
        HOME: client.dir,
        HOSTNAME: '127.0.0.1',
        PORT: String(client.port),
        SETUP_KEY: random(),
        AUTH_BROWSER_ORIGIN: f.origin,
        BACKEND_BASE_URL: 'http://127.0.0.1:' + client.backend,
        VALKEY_URL: 'redis://:' + password + '@127.0.0.1:' + port + '/0',
      },
    });
    for (let i = 0; i < 100; i++) {
      check(valkey.exitCode === null && next.exitCode === null, 'frontend startup');
      const health = await fetch('http://127.0.0.1:' + client.port + '/healthz')
        .then((r) => r.json())
        .catch(() => null);
      if (health?.status === 'ok') {
        check(
          ['v0.0.26+unknown', 'v0.0.26'].includes(health.version) &&
            require(path.join(root, 'frontend/package.json')).version === '0.0.26',
          'frontend version',
        );
        break;
      }
      check(i < 99, 'frontend readiness');
      await sleep(150);
    }
    await run();
  } finally {
    await stop(next);
    await stop(valkey);
    client.port = null;
  }
}
async function main() {
  await withCluster(async (start) => {
    for (const name of ['google', 'apple']) {
      const sim = new Simulation(name);
      await start(
        name,
        async (f) => {
          sim.f = f;
          await withBrowser('chromium', f, async (browser) => {
            await scenario(f, browser, 'chromium', options(sim, 'preview'));
            if (!results.at(-1).pass) return;
            await commandLine(browser, sim, true);
            await commandLine(browser, sim, false);
            await withFrontend(f, () => web(browser, sim));
          });
        },
        sim,
      );
    }
  });
  if (results.length !== 8 || results.some((r) => !r.pass)) process.exitCode = 1;
}
main().catch(fail);
