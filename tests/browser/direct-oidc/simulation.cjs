// Account-free sign-in test. Requires the separate, debug-only simulation executable.
const { randomBytes, generateKeyPairSync, createHash, sign, verify } = require('node:crypto');
const { once } = require('node:events');
const net = require('node:net');
const path = require('node:path');
const { setTimeout: sleep } = require('node:timers/promises');
const { withCluster, check } = require('./fixture.cjs');
const { scenario, withBrowser, results, names, fail } = require('./browsers.cjs');
const random = () => randomBytes(32).toString('base64url');
const encode = (data) => Buffer.from(JSON.stringify(data)).toString('base64url');
const decode = (value) => JSON.parse(Buffer.from(value, 'base64url'));
const subject = 'synthetic-person';
const relay = 'oidc-test@privaterelay.appleid.com';

class Simulation {
  constructor(name) {
    this.f = { apple: name === 'apple' };
    this.rotate();
    this.codes = new Map();
    this.exchanges = 0;
    this.requests = [];
    this.socketErrors = [];
  }
  rotate() {
    this.kid = random();
    this.keys = generateKeyPairSync('rsa', { modulusLength: 2048 });
  }
  async start(dir) {
    this.server = net.createServer((socket) => {
      let buffer = '';
      socket.on('error', (e) => this.socketErrors.push(e.code));
      socket.on('data', (chunk) => {
        buffer += chunk;
        if (!buffer.endsWith('\n')) return;
        let data;
        try {
          data = JSON.stringify(this.handle(JSON.parse(buffer)));
        } catch (e) {
          this.error = e.safe ? e.message : 'synthetic request';
          data = '{}';
        }
        const payload = Buffer.from(data);
        const header = Buffer.alloc(4);
        header.writeUInt32BE(payload.length);
        socket.end(Buffer.concat([header, payload]));
      });
    });
    this.server.listen(path.join(dir, 'simulation.sock'));
    await once(this.server, 'listening');
  }
  async stop() {
    await new Promise((resolve) => this.server.close(resolve));
  }
  issue(fields, flow) {
    const code = random();
    this.codes.set(code, { fields, flow });
    if (this.f.apple && flow === 'first-poll')
      return {
        code,
        user: JSON.stringify({
          name: { firstName: 'Test', lastName: 'Person' },
          email: 'unsigned@example.invalid',
        }),
      };
    return { code };
  }
  handle({ url, method, basic, body }) {
    const { apple, clientId, publicKey, googleSecret } = this.f;
    this.requests.push(
      method === 'POST' ? 'grant' : url.endsWith('openid-configuration') ? 'metadata' : 'keys',
    );
    const issuer = apple ? 'https://appleid.apple.com' : 'https://accounts.google.com';
    if (method === 'GET' && url === issuer + '/.well-known/openid-configuration')
      return require(apple ? './apple.json' : './google.json');
    const jwks = apple ? 'https://appleid.apple.com/auth/keys' : 'https://www.googleapis.com/oauth2/v3/certs';
    const token = apple ? 'https://appleid.apple.com/auth/token' : 'https://oauth2.googleapis.com/token';
    if (url === jwks && method === 'GET') {
      this.servedKey = this.kid;
      return {
        keys: [{ ...this.keys.publicKey.export({ format: 'jwk' }), alg: 'RS256', use: 'sig', kid: this.kid }],
      };
    }
    check(url === token && method === 'POST', 'unexpected token endpoint or method');
    const params = new URLSearchParams(body);
    const code = params.get('code');
    const grant = this.codes.get(code);
    check(grant && this.codes.delete(code), 'single use fixture grant');
    const { fields, flow } = grant;
    check(
      params.get('grant_type') === 'authorization_code' &&
        params.get('redirect_uri') === fields.get('redirect_uri'),
      'grant type or redirect',
    );
    const verifier = params.get('code_verifier');
    check(
      verifier && createHash('sha256').update(verifier).digest('base64url') === fields.get('code_challenge'),
      'verifier does not match S256',
    );
    const now = Math.floor(Date.now() / 1000);
    if (apple) {
      check(!basic && params.get('client_id') === clientId, 'Services ID');
      const parts = params.get('client_secret')?.split('.');
      check(parts?.length === 3, 'missing assertion');
      const [h, p, sig] = parts;
      const header = decode(h),
        payload = decode(p);
      check(
        header.alg === 'ES256' &&
          header.kid === 'K000000001' &&
          payload.iss === 'TEAM000001' &&
          payload.sub === clientId &&
          payload.aud === issuer &&
          payload.exp - payload.iat === 300 &&
          payload.iat <= now + 1 &&
          payload.exp > now,
        'Apple assertion claims',
      );
      check(
        verify(
          'sha256',
          Buffer.from(h + '.' + p),
          { key: publicKey, dsaEncoding: 'ieee-p1363' },
          Buffer.from(sig, 'base64url'),
        ),
        'Apple assertion signature',
      );
    } else {
      check(
        basic === 'Basic ' + Buffer.from(clientId + ':' + googleSecret).toString('base64') &&
          !params.has('client_secret'),
        'Google client authentication',
      );
    }
    if (flow === 'rotated-bff') this.rotate();
    const claims = {
      iss: issuer,
      aud: clientId,
      sub: flow === 'preview' ? 'synthetic-preview' : subject,
      iat: now,
      exp: now + 600,
      nonce: flow === 'wrong-nonce' ? random() : fields.get('nonce'),
    };
    if (flow === 'first-poll')
      Object.assign(
        claims,
        apple
          ? { email: relay, email_verified: 'true', is_private_email: 'true' }
          : {
              email: 'synthetic@example.invalid',
              email_verified: true,
              hd: 'example.invalid',
              name: 'Test Person',
            },
      );
    const input = encode({ alg: 'RS256', typ: 'JWT', kid: this.kid }) + '.' + encode(claims);
    const signature = sign('RSA-SHA256', Buffer.from(input), this.keys.privateKey).toString('base64url');
    this.exchanges++;
    return {
      access_token: random(),
      token_type: 'Bearer',
      expires_in: 600,
      id_token: input + '.' + signature,
    };
  }
}

async function activate(f, verified) {
  const candidate_id = f.candidate.id;
  const receipt = verified.candidate?.verification_receipt;
  check(
    receipt && verified.candidate.state === 'verified' && !verified.access_token && !verified.refresh_token,
    'preview should issue only a receipt',
  );
  check(f.profile().length === 0, 'preview created a user');
  const { approval } = await f.api(
    'iam/credential-approvals',
    {
      password: f.pass,
      operation: {
        kind: 'activate_security_candidate',
        candidate_id,
        group: 'authentication',
        expected_revision: 1,
      },
    },
    f.bearer,
  );
  await f.api(
    'admin/runtime-settings/security-candidates/' + candidate_id + '/activate',
    { expected_revision: 1, verification_receipt: receipt },
    f.bearer,
    [200],
    { 'X-Hubuum-Credential-Approval': approval },
  );
  const methods = (await f.api('auth/methods')).methods;
  const selected = methods.find((m) => m.provider_id === f.provider);
  check(
    selected?.kind === 'oidc' && selected.fresh_authentication === false && selected.browser_available,
    'method capabilities',
  );
  const recovery = await f.local();
  await f.api('auth/validate', undefined, recovery);
  await f.api('auth/logout', {}, recovery);
}

async function validateSession(f, session, flow) {
  check(session.access_token && session.refresh_token, 'missing Hubuum session');
  const bearer = 'Bearer ' + session.access_token;
  await f.api('auth/validate', undefined, bearer);
  const { principal } = await f.api('iam/me', undefined, bearer);
  check(principal.name === subject && principal.identity_scope === f.name, 'subject mapping');
  f.userId ??= principal.principal_id;
  check(f.userId === principal.principal_id, 'duplicate identity');
  const groups = await f.api('iam/me/groups', undefined, bearer);
  check(Array.isArray(groups) && groups.length === 0, 'unexpected group assignment');
  const profiles = f.profile();
  check(profiles.length === 1 && profiles[0].subject === subject, 'unexpected additional user');
  if (f.apple && (flow === 'first-poll' || f.initialProfileVerified)) {
    check(profiles[0].email === relay && profiles[0].name === 'Test Person', 'first profile not retained');
    f.initialProfileVerified = true;
  }
  if (flow === 'first-poll') {
    const outcome = await f.api(
      'auth/interactions',
      {
        client_id: 'oidc-qa',
        provider_id: f.provider,
        purpose: 'credential_approval',
        delivery: 'poll',
        operation: { kind: 'create_token', principal_id: f.userId, token: { name: 'unsupported' } },
      },
      bearer,
      [422],
    );
    check(outcome.reason === 'capability_unsupported', 'unexpected privileged capability');
  }
  await f.api('auth/logout', {}, bearer);
  await f.api('auth/validate', undefined, bearer, [401]);
}

function options(sim, flow) {
  const preview = flow === 'preview',
    bff = flow.endsWith('bff');
  const nonce = random();
  const count = sim.exchanges;
  const offset = sim.requests.length;
  return {
    diagnostics: () => ({
      fixtureRequests: sim.requests.slice(offset),
      socketErrors: sim.socketErrors.slice(),
    }),
    flow,
    begin: preview
      ? undefined
      : {
          purpose: 'login',
          ...(bff ? { delivery: 'bff', return_target_id: 'bff', return_nonce: nonce } : {}),
        },
    reply: (fields) => sim.issue(fields, flow),
    after: async ({ page, ctx, complete, first, row, href, submit, started }) => {
      check(!sim.error, sim.error || 'fixture exchange');
      check(sim.exchanges === count + 1, 'exchange did not reach simulation');
      row.clientAuth = sim.f.apple ? 'ES256' : 'basic';
      row.s256 = 'matched';
      if (flow === 'wrong-nonce') {
        check(
          first.status === 401 && (await complete([409])).reason === 'interaction_failed',
          'invalid nonce accepted',
        );
        row.nonceRejected = true;
        return;
      }
      check(first.status === 303, 'expected callback redirect');
      check(sim.kid === sim.servedKey, 'new issuer key not fetched');
      await page.getByRole('heading', { name: 'Approve this request?' }).waitFor();
      if (sim.f.apple)
        check(
          !(await ctx.cookies(sim.f.origin)).some((c) => c.name.startsWith('__Host-hubuum.apple.')),
          'Apple cookie not expired',
        );
      const denied = flow === 'deny';
      await page.getByRole('button', { name: denied ? 'Deny' : 'Approve' }).click();
      await page
        .getByRole('heading', {
          name: bff ? 'Test client returned' : denied ? 'Request denied' : 'Request approved',
        })
        .waitFor();
      if (bff) {
        const returned = new URL(page.url());
        check(
          returned.origin + returned.pathname === 'https://bff.hubuum.test/return' &&
            returned.searchParams.size === 2 &&
            returned.searchParams.get('nonce') === nonce &&
            returned.searchParams.get('interaction_id') === started.id &&
            !returned.hash,
          'BFF return binding',
        );
        row.handoff = 'id and nonce only';
      }
      if (denied) {
        const d = await complete([403]);
        check(d.reason === 'access_denied' && !d.access_token, 'denied request issued session');
        row.completion = d.reason;
      } else {
        const reply = await complete([200]);
        if (preview) await activate(sim.f, reply);
        else {
          await validateSession(sim.f, reply, flow);
          if (sim.f.apple)
            row.firstProfile = sim.f.initialProfileVerified ? 'verified' : 'blocked by initial login failure';
        }
        row.completion = preview
          ? 'verified and activated in simulation'
          : 'session validated and logged out';
        if (!preview) {
          const replay = await complete([409]);
          check(replay.reason === 'interaction_consumed' && !replay.access_token, 'completion replay');
        }
      }
      await page.goto(href);
      const repeat = await submit(page, 'repeat callback');
      row.replay = repeat.status;
      check([401, 409].includes(repeat.status) && sim.exchanges === count + 1, 'repeat exchange');
    },
  };
}

async function main() {
  await withCluster(async (start) => {
    for (const name of ['google', 'apple']) {
      const sim = new Simulation(name);
      await start(
        name,
        async (f) => {
          sim.f = f;
          let last = 0;
          for (const engine of names) {
            const flows =
              engine === 'chromium'
                ? ['preview', 'first-poll', 'rotated-bff', 'deny', 'wrong-nonce']
                : ['repeat-poll', 'repeat-bff'];
            await withBrowser(engine, f, async (browser) => {
              for (const flow of flows) {
                await sleep(Math.max(0, 5000 - (Date.now() - last)));
                last = Date.now();
                await scenario(f, browser, engine, options(sim, flow));
                if (flow === 'preview' && !results.at(-1).pass) break;
              }
            });
            if (!f.userId && results.at(-1).flow === 'preview') break;
          }
        },
        sim,
      );
    }
  });
  if (results.length !== 18 || results.some((r) => !r.pass)) process.exitCode = 1;
}
if (require.main === module) main().catch(fail);
module.exports = { Simulation, options, subject };
