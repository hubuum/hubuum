// Uses new Playwright contexts only. The proxy connects only to loopback.
// Public discovery and JWKS lookups run in Hubuum. Provider pages are in-memory fixtures.
const pw = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
const { withCluster, check } = require('./fixture.cjs');
const names = ['chromium', 'firefox', 'webkit'];
const client = 'oidc-qa';
const results = [];
const esc = (v) => v.replaceAll('&', '&amp;').replaceAll('"', '&quot;').replaceAll('<', '&lt;');
function form(action, post, values) {
  return (
    '<!doctype html><title>Local provider fixture</title><form action="' +
    esc(action) +
    '" method="' +
    (post ? 'post' : 'get') +
    '">' +
    Object.entries(values)
      .map(([k, v]) => '<input type=hidden name="' + esc(k) + '" value="' + esc(v) + '">')
      .join('') +
    '<button>Return test result</button></form>'
  );
}

function validateLink(fixture, href) {
  const { apple, origin, provider, clientId } = fixture;
  const u = new URL(href);
  const endpoint = apple
    ? 'https://appleid.apple.com/auth/authorize'
    : 'https://accounts.google.com/o/oauth2/v2/auth';
  check(u.origin + u.pathname === endpoint && !u.hash, 'authorization endpoint');
  const fields = u.searchParams;
  const want = {
    response_type: 'code',
    response_mode: apple ? 'form_post' : 'query',
    client_id: clientId,
    code_challenge_method: 'S256',
    redirect_uri: origin + '/api/v1/auth/callbacks/' + provider,
  };
  for (const [key, value] of Object.entries(want))
    check(fields.getAll(key).length === 1 && fields.get(key) === value, 'authorization field ' + key);
  for (const key of ['nonce', 'state', 'code_challenge'])
    check(fields.getAll(key).length === 1 && fields.get(key).length >= 20, 'missing ' + key);
  check(/^[\w-]{43}$/.test(fields.get('code_challenge')), 'challenge encoding');
  check(
    fields.get('scope')?.split(' ').sort().join(' ') ===
      (apple ? 'email name openid' : 'email openid profile'),
    'scopes',
  );
  for (const key of ['code_verifier', 'client_secret', 'access_type', 'prompt', 'access_token', 'id_token'])
    check(!fields.has(key), 'unexpected ' + key);
  return fields;
}
async function scenario(f, browser, engine, options = {}) {
  const { api, apple, origin, provider, bearer, callbacks, candidate } = f;
  const row = {
    provider: f.name,
    engine,
    version: browser.version(),
    flow: options.flow || 'cancel',
    pass: false,
  };
  results.push(row);
  const ctx = await browser.newContext({ ignoreHTTPSErrors: true, serviceWorkers: 'block' });
  const page = await ctx.newPage();
  page.setDefaultTimeout(8500);
  let stage = 'begin';
  const failures = [];
  page.on('response', (r) => {
    if (r.status() >= 400 && r.request().isNavigationRequest()) failures.push(r.status());
  });
  try {
    const started = options.start
      ? await options.start(ctx, page, row)
      : await api(
          'auth/interactions',
          {
            client_id: client,
            provider_id: provider,
            delivery: 'poll',
            ...(options.begin || { purpose: 'provider_verification', candidate_id: candidate.id }),
          },
          options.begin ? undefined : bearer,
        );
    const entry = origin + '/api/v1/auth/interactions/browser';
    check(started.next.verification_uri === entry, 'verification URI');
    const complete = (allowed) =>
      api(
        'auth/interactions/' + started.id + '/complete',
        { client_id: client },
        'Hubuum-Interaction ' + started.redemption_secret,
        allowed,
      );
    stage = 'hosted entry';
    const entryReply = await page.goto(entry);
    check(
      entryReply.status() === 200 && entryReply.headers()['cache-control'] === 'no-store',
      'entry HTTP status/cache policy',
    );
    await page.getByLabel('Verification code').fill(started.next.user_code);
    await page.getByRole('button', { name: 'Continue' }).click();
    stage = 'browser binding';
    await page.locator('form[action$="/provider"] button').click();
    stage = 'provider redirect';
    const link = page.getByRole('link', { name: 'Continue to sign in' });
    const href = await link.getAttribute('href');
    check(
      !started.redemption_secret || !(await page.content()).includes(started.redemption_secret),
      'client secret reached the browser',
    );
    const fields = validateLink(f, href);
    const cookies = await ctx.cookies(origin);
    started.id ??= fields.get('state').split('.')[0];
    for (const [name, mode] of [['auth', 'Lax'], ...(apple ? [['apple', 'None']] : [])]) {
      const cookie = cookies.find((c) => c.name === '__Host-hubuum.' + name + '.' + started.id);
      check(
        cookie?.httpOnly &&
          cookie.secure &&
          cookie.sameSite === mode &&
          cookie.path === '/' &&
          cookie.domain === new URL(origin).hostname,
        name + ' cookie attributes',
      );
    }
    row.authorization = 'ok';
    const callback = fields.get('redirect_uri');
    const values = {
      state: fields.get('state'),
      ...(apple ? {} : { iss: 'https://accounts.google.com' }),
      ...(options.reply
        ? options.reply(fields)
        : { error: apple ? 'user_cancelled_authorize' : 'access_denied' }),
    };
    const body = form(callback, apple, values);
    let referred = false;
    await ctx.route(
      (url) => url.href === href,
      (route) => {
        referred ||= Boolean(route.request().headers().referer);
        return route.fulfill({ status: 200, contentType: 'text/html', body });
      },
    );
    stage = 'local provider page';
    await link.click();
    await page.getByRole('button', { name: 'Return test result' }).waitFor();
    check(!referred, 'provider received a referrer');
    const submit = async (page, phase) => {
      stage = phase;
      const before = callbacks.length;
      const [response] = await Promise.all([
        page.waitForResponse((r) => r.url().split('?')[0] === callback),
        page.getByRole('button', { name: 'Return test result' }).click(),
      ]);
      const observed = callbacks[before];
      check(observed?.status === response.status(), 'missing callback observation');
      check(observed.method === (apple ? 'POST' : 'GET'), 'callback method');
      return observed;
    };
    if (apple && !options.reply) {
      const other = await ctx.newPage();
      await ctx.route('https://other.test/cancel', (route) =>
        route.fulfill({ contentType: 'text/html', body }),
      );
      await other.goto('https://other.test/cancel');
      const rejected = await submit(other, 'unregistered form origin');
      row.otherOrigin = rejected.status;
      check(
        rejected.status === 401 && rejected.origin === 'https://other.test' && rejected.apple,
        'wrong-origin rejection',
      );
      await other.close();
    }
    const first = await submit(page, 'provider callback');
    row.http = first.status;
    row.callbackMs = first.durationMs;
    row.ordinaryCookie = first.ordinary;
    row.appleCookie = first.apple;
    check(
      apple
        ? first.origin === 'https://appleid.apple.com' && first.apple && !first.ordinary
        : first.ordinary && !first.apple,
      'cross-site cookie selection',
    );
    if (options.after) {
      await options.after({ page, ctx, complete, first, row, href, submit, started });
    } else {
      check(first.status === 401, 'cancellation HTTP ' + first.status);
      await page.getByRole('heading', { name: 'Authentication stopped' }).waitFor();
      stage = 'completion after cancellation';
      const failed = await complete([409]);
      check(
        failed.reason === 'interaction_failed' && !failed.candidate && !failed.access_token,
        'terminal cancellation',
      );
      row.completion = failed.reason;
      await page.goto(href);
      const second = await submit(page, 'repeated callback');
      row.replay = second.status;
      check([401, 409].includes(second.status), 'repeat callback accepted');
      const again = await complete([409]);
      check(
        again.reason === 'interaction_failed' && !again.candidate && !again.access_token,
        'repeat completion',
      );
      const methods = (await api('auth/methods')).methods;
      check(methods.length === 1 && methods[0].provider_id === 'local', 'provider unexpectedly activated');
    }
    row.pass = true;
  } catch (e) {
    row.failedAt = stage;
    row.failedResponses = failures;
    if (options.diagnostics) Object.assign(row, options.diagnostics());
    row.reason = e.safe
      ? e.message
      : e.message.match(/net::[A-Z_]+|NS_ERROR_[A-Z_]+|Timeout \d+ms/)?.[0] || e.name;
    row.pageStatus =
      (await page
        .locator('h1')
        .first()
        .textContent({ timeout: 300 })
        .catch(() => '')) === 'Authentication stopped'
        ? 'stopped'
        : 'other';
  } finally {
    await ctx.close();
    console.log(JSON.stringify(row));
  }
}

async function withBrowser(engine, f, test) {
  const fs = require('node:fs');
  const home = fs.mkdtempSync(require('node:path').join(require('node:os').tmpdir(), 'oidc-browser-'));
  try {
    fs.mkdirSync(home + '/Downloads', { mode: 0o700 });
    for (const base of ['Application Support', 'Caches'])
      fs.mkdirSync(home + '/Library/' + base + '/Firefox/Profiles', { recursive: true });
    const env = { ...process.env, HOME: home, CFFIXED_USER_HOME: home };
    const opts =
      engine === 'firefox'
        ? {
            firefoxUserPrefs: {
              'browser.download.folderList': 2,
              'browser.download.dir': home + '/test-downloads',
            },
          }
        : {};
    const browser = await pw[engine].launch({ headless: true, env, proxy: { server: f.proxyURL }, ...opts });
    try {
      await test(browser);
    } finally {
      await browser.close();
    }
  } finally {
    await fs.promises.rm(home, { recursive: true, force: true, maxRetries: 6, retryDelay: 150 });
  }
}
async function main() {
  await withCluster(async (start) => {
    for (const name of ['google', 'apple'])
      await start(name, async (f) => {
        for (const engine of names) {
          try {
            await withBrowser(engine, f, (b) => scenario(f, b, engine));
          } catch (e) {
            console.log(
              JSON.stringify({
                provider: name,
                engine,
                pass: false,
                failedAt: 'browser setup or cleanup',
                reason: e.code || e.name,
              }),
            );
            process.exitCode = 1;
          }
        }
      });
  });
  if (results.length !== 6 || results.some((row) => !row.pass)) process.exitCode = 1;
}
function fail(e) {
  console.error('Fixture stopped', e.safe ? e.message : e.code || e.name, e.status || '');
  process.exitCode = 1;
}
if (require.main === module) main().catch(fail);
module.exports = { scenario, withBrowser, results, names, fail };
