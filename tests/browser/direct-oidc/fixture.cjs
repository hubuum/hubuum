// Local-only disposable infrastructure. Never targets an existing database or service.
const fs = require('node:fs');
const { spawn, execFileSync } = require('node:child_process');
const { once } = require('node:events');
const { randomBytes, generateKeyPairSync } = require('node:crypto');
const path = require('node:path');
const http = require('node:http');
const https = require('node:https');
const net = require('node:net');
const { setTimeout: sleep } = require('node:timers/promises');
const ip = '127.0.0.1';
const host = 'auth.hubuum.test';
const random = () => randomBytes(32).toString('hex');
const root = path.resolve(process.env.QA_ROOT || process.cwd());
const bin = path.join(root, 'server/target/debug');
const pg = (name) => path.join(root, 'pg/bin', name);
const cmd = (program, args, cwd, env) =>
  execFileSync(program, args, {
    cwd,
    env,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 90000,
  });
const listen = async (server) => {
  server.listen(0, ip);
  await once(server, 'listening');
  return server.address().port;
};
const freePort = async () => {
  const server = net.createServer();
  const port = await listen(server);
  await new Promise((resolve) => server.close(resolve));
  return port;
};
function check(pass, label) {
  if (!pass) throw Object.assign(new Error(label), { safe: true });
}

async function withCluster(run) {
  const dir = fs.mkdtempSync(path.join(root, 'run-'));
  const env = { PATH: process.env.PATH, HOME: dir, LC_ALL: 'C', LANG: 'C' };
  const pw = random();
  const passwordFile = path.join(dir, 'password');
  fs.writeFileSync(passwordFile, pw, { mode: 0o600 });
  const data = path.join(dir, 'data');
  const port = await freePort();
  let running = false;
  try {
    cmd(
      pg('initdb'),
      ['-D', data, '-U', 'fixture', '-E', 'UTF8', '--auth=scram-sha-256', '--pwfile', passwordFile],
      dir,
      env,
    );
    cmd(
      pg('pg_ctl'),
      ['-D', data, '-l', path.join(dir, 'pg.log'), '-o', '-h 127.0.0.1 -k "" -p ' + port, '-w', 'start'],
      dir,
      env,
    );
    running = true;
    cmd(
      'openssl',
      [
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-days',
        '1',
        '-subj',
        '/CN=' + host,
        '-addext',
        'subjectAltName=DNS:' + host,
        '-keyout',
        'key.pem',
        '-out',
        'cert.pem',
      ],
      dir,
      env,
    );
    const tls = {
      key: fs.readFileSync(path.join(dir, 'key.pem')),
      cert: fs.readFileSync(path.join(dir, 'cert.pem')),
    };
    await run(async (name, test, simulation) => {
      const db = name + '_' + random().slice(0, 10);
      cmd(pg('createdb'), ['-U', 'fixture', '-h', ip, '-p', String(port), db], dir, {
        ...env,
        PGPASSWORD: pw,
      });
      const dbUrl = 'postgres://fixture:' + pw + '@' + ip + ':' + port + '/' + db;
      const profile = () =>
        JSON.parse(
          cmd(
            pg('psql'),
            [
              '-X',
              '-At',
              '-v',
              'ON_ERROR_STOP=1',
              '-U',
              'fixture',
              '-h',
              ip,
              '-p',
              String(port),
              '-d',
              db,
              '-c',
              "SELECT COALESCE(json_agg(json_build_object('subject',external_subject,'email',email,'name',proper_name)), '[]') FROM users JOIN principals USING (id) WHERE provider_managed",
            ],
            dir,
            { ...env, PGPASSWORD: pw },
          ),
        );
      if (simulation) await simulation.start(dir);
      try {
        const serverPath = simulation ? path.join(root, 'simulation-only') : null;
        await withServer({ dir, env, tls, dbUrl, name, serverPath }, (f) => test({ ...f, profile }));
      } finally {
        if (simulation) await simulation.stop();
      }
    });
  } finally {
    if (running) cmd(pg('pg_ctl'), ['-D', data, '-m', 'fast', '-w', 'stop'], dir, env);
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

async function withServer({ dir, env, tls, dbUrl, name, serverPath }, test) {
  const backend = await freePort();
  const callbacks = [];
  const client = { port: null, backend, dir };
  const front = https.createServer(tls, (req, res) => {
    if (req.headers.host === 'console.hubuum.test' && client.port) {
      const upstream = http.request(
        {
          hostname: ip,
          port: client.port,
          path: req.url,
          method: req.method,
          headers: {
            ...req.headers,
            'x-forwarded-host': req.headers.host,
            'x-forwarded-proto': 'https',
            'x-forwarded-port': '443',
          },
        },
        (reply) => {
          res.writeHead(reply.statusCode, reply.headers);
          reply.pipe(res);
        },
      );
      upstream.on('error', () => res.writeHead(502).end());
      return req.pipe(upstream);
    }
    if (req.headers.host === 'bff.hubuum.test' && req.method === 'GET' && req.url.startsWith('/return?')) {
      res.writeHead(200, { 'Content-Type': 'text/html', 'Cache-Control': 'no-store' });
      return res.end('<h1>Test client returned</h1>');
    }
    if (req.headers.host !== new URL(origin).host) return res.writeHead(400).end();
    const began = Date.now();
    const upstream = http.request(
      { hostname: ip, port: backend, path: req.url, method: req.method, headers: req.headers },
      (reply) => {
        if (req.url.startsWith('/api/v1/auth/callbacks/')) {
          const names = (req.headers.cookie || '').split(/;\s*/).map((s) => s.split('=')[0]);
          callbacks.push({
            method: req.method,
            status: reply.statusCode,
            durationMs: Date.now() - began,
            origin: req.headers.origin,
            apple: names.some((n) => n.startsWith('__Host-hubuum.apple.')),
            ordinary: names.some((n) => n.startsWith('__Host-hubuum.auth.')),
          });
        }
        res.writeHead(reply.statusCode, reply.headers);
        reply.pipe(res);
      },
    );
    upstream.on('error', () => res.writeHead(502).end());
    req.pipe(upstream);
  });
  const port = await listen(front);
  const origin = 'https://' + host + ':' + port;
  const proxy = http.createServer((req, res) => res.writeHead(403).end());
  const sockets = new Set();
  proxy.on('connect', (req, client, head) => {
    if (
      req.url !== host + ':' + port &&
      req.url !== 'bff.hubuum.test:443' &&
      req.url !== 'console.hubuum.test:443'
    )
      return client.destroy();
    const local = net.connect(port, ip, () => {
      client.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      if (head.length) local.write(head);
      local.pipe(client).pipe(local);
    });
    sockets.add(client);
    client.on('close', () => {
      sockets.delete(client);
      local.destroy();
    });
    client.on('error', () => local.destroy());
    local.on('error', () => client.destroy());
  });
  const proxyURL = 'http://127.0.0.1:' + (await listen(proxy));
  const base = {
    ...env,
    HUBUUM_DATABASE_URL: dbUrl,
    HUBUUM_TOKEN_HASH_KEY: random(),
    HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF: 'fixture',
    HUBUUM_RUNTIME_SETTINGS_KEY_FIXTURE: 'base64:' + randomBytes(32).toString('base64'),
  };
  const appEnv = {
    ...base,
    HUBUUM_BIND_IP: ip,
    HUBUUM_BIND_PORT: String(backend),
    HUBUUM_AUTH_BROWSER: JSON.stringify({
      origin,
      return_targets: [
        { id: 'bff', client_id: 'oidc-qa', uri: 'https://bff.hubuum.test/return' },
        {
          id: 'frontend',
          client_id: 'hubuum-frontend',
          uri: 'https://console.hubuum.test/_hubuum-bff/auth/interactions/return',
        },
      ],
    }),
  };
  const admin = (...args) => cmd(path.join(bin, 'hubuum-admin'), args, dir, base);
  let app;
  try {
    admin('--migrate');
    app = spawn(serverPath || path.join(bin, 'hubuum-server'), [], {
      cwd: dir,
      env: appEnv,
      stdio: 'ignore',
    });
    const endpoint = 'http://127.0.0.1:' + backend;
    for (let n = 0; n < 120; n++) {
      check(app.exitCode === null, 'server exited during startup');
      if (
        await fetch(endpoint + '/readyz')
          .then((r) => r.ok)
          .catch(() => false)
      )
        break;
      await sleep(250);
      check(n < 119, 'readiness timeout');
    }
    const pass = admin('--reset-password', 'admin').match(/reset to: ([^\r\n]+)/)?.[1];
    check(pass, 'admin bootstrap');
    const api = async (resource, body, authorization, allowed = [200, 201, 204], headers = {}) => {
      const response = await fetch(endpoint + '/api/v1/' + resource, {
        method: body ? 'POST' : 'GET',
        headers: {
          'Content-Type': 'application/json',
          ...headers,
          ...(authorization ? { Authorization: authorization } : {}),
        },
        body: body ? JSON.stringify(body) : undefined,
      });
      const data = await response.json().catch(() => ({}));
      const reason = /^[a-z_]{2,45}$/.test(data.reason) ? data.reason : 'no reason';
      check(
        allowed.includes(response.status),
        resource.split('/').slice(0, 2).join('/') + ' HTTP ' + response.status + ' ' + reason,
      );
      return data;
    };
    const local = async () =>
      'Bearer ' +
      (await api('auth/login', { name: 'admin', password: pass, client_id: 'oidc-qa' })).access_token;
    const bearer = await local();
    try {
      const methods = (await api('auth/methods')).methods;
      check(methods.length === 1 && methods[0].provider_id === 'local', 'unexpected initial auth methods');
      const clientId = 'com.example.hubuum.test';
      const spec = JSON.parse(
        cmd(
          'python3',
          [
            '-I',
            '-S',
            'tests/python/run.py',
            'integration',
            'direct-oidc',
            name,
            '--client-id',
            clientId,
            '--plan',
          ],
          path.join(root, 'server'),
          env,
        ),
      );
      const apple = name === 'apple';
      const keyPair = generateKeyPairSync('ec', { namedCurve: 'prime256v1' });
      const credential = apple
        ? JSON.stringify({
            team_id: 'TEAM000001',
            key_id: 'K000000001',
            private_key: keyPair.privateKey.export({ format: 'pem', type: 'pkcs8' }),
          })
        : random();
      spec.providers[0].configuration.credential.value = credential;
      const candidates = 'admin/runtime-settings/security-candidates';
      const candidate = await api(candidates, spec, bearer);
      const provider = candidate.providers[0].provider_id;
      check(/^[a-f0-9-]{36}$/.test(provider), 'candidate UUID');
      await test({
        name,
        apple,
        client,
        origin,
        proxyURL,
        callbacks,
        api,
        local,
        bearer,
        pass,
        candidate,
        provider,
        clientId,
        publicKey: keyPair.publicKey,
        googleSecret: apple ? null : credential,
      });
    } finally {
      await api('auth/logout', {}, bearer);
    }
  } finally {
    for (const socket of sockets) socket.destroy();
    proxy.close();
    front.closeAllConnections();
    front.close();
    if (app?.pid && app.exitCode === null && app.signalCode === null) {
      const exit = once(app, 'exit');
      app.kill('SIGTERM');
      const killer = setTimeout(() => app.kill('SIGKILL'), 3000);
      await exit;
      clearTimeout(killer);
    }
  }
}

module.exports = { withCluster, check, root, freePort };
