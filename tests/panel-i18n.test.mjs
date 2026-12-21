import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';

const html = readFileSync(new URL('../panel/index.html', import.meta.url), 'utf8');
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
const localeCode = script.slice(script.indexOf('var translations ='), script.indexOf('var state ='));

function localizer(hostLocale, osLocale = 'en-US') {
  const api = { locale: hostLocale };
  return runInNewContext(localeCode + '\n({ api, translations, t, workerText, currentLocale, setLocale: () => { locale = currentLocale(); } })', {
    api,
    navigator: { language: osLocale },
  });
}

test('panel labels prioritize Orca locale over OS and fall back to English', () => {
  const i18n = localizer('en-US', 'zh-CN');
  assert.equal(i18n.t('连接设置'), 'Connection settings');
  assert.equal(i18n.workerText('认证失败'), 'Authentication failed');
  i18n.api.locale = 'zh-CN';
  i18n.setLocale();
  assert.equal(i18n.t('连接设置'), '连接设置');
  assert.equal(i18n.workerText('认证失败'), '认证失败');
  i18n.api.locale = 'fr-FR';
  i18n.setLocale();
  assert.equal(i18n.t('连接设置'), 'Connection settings');
});

test('all declared panel translations have English entries', () => {
  const { translations } = localizer('en-US');
  const textKeys = Array.from(script.matchAll(/\bt\(("(?:\\.|[^"\\])*")\)/g), (m) => JSON.parse(m[1]));
  const staticKeys = Array.from(html.matchAll(/data-i18n(?:-title|-aria-label|-placeholder)?="([^"]+)"/g), (m) => m[1]);
  for (const key of [...textKeys, ...staticKeys]) {
    assert.ok(Object.hasOwn(translations, key), `Missing translation: ${key}`);
    assert.equal(typeof translations[key], 'string');
  }
});

test('worker status localization retains dynamic values and unknown service messages', () => {
  const { workerText } = localizer('en-US');
  assert.equal(workerText('运行中 · 已连接 3 个'), 'Running · 3 connected');
  assert.equal(workerText('连接断开（code=1006）'), 'Connection closed (code=1006)');
  assert.equal(workerText('配置失败：连接不存在'), 'Setup failed: Connection not found');
  assert.equal(workerText('服务端自定义错误'), '服务端自定义错误');
});
