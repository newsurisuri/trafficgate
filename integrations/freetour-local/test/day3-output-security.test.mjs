import { test } from 'node:test';
import assert from 'node:assert/strict';

test('invalid timezone in an error is rendered as text rather than HTML', async () => {
  const originalDocument = globalThis.document;
  const OriginalFormData = globalThis.FormData;
  const maliciousZone = '<img src=x onerror=alert(1)>';
  const form = { addEventListener() {}, elements: { stopMinutes: { value: '' } } };
  const cards = {
    innerHTML: '',
    replaceChildren(...children) { this.children = children; },
  };
  const recommendation = { textContent: '' };
  const elements = {
    scenario: form,
    resultCards: cards,
    recommendResult: recommendation,
    skipStop: { addEventListener() {} },
  };
  globalThis.document = {
    getElementById(id) { return elements[id]; },
    createElement(tag) {
      return { tag, textContent: '', append(...children) { this.children = children; } };
    },
  };
  globalThis.FormData = class {
    *[Symbol.iterator]() {
      yield* Object.entries({
        date: '2030-04-29', departureTime: '13:30', departureZone: maliciousZone,
        driveMinutes: '130', stopMinutes: '30', bufferMinutes: '0', deadlineTime: '16:00',
      });
    }
  };

  try {
    await import('../public/day3.mjs');
    const [article] = cards.children;
    assert.equal(article.className, 'result-card unknown');
    assert.equal(article.children[0].textContent, '입력 확인 필요');
    assert.match(article.children[1].textContent, /<img src=x onerror=alert\(1\)>/);
    assert.equal(cards.innerHTML, '');
  } finally {
    globalThis.document = originalDocument;
    globalThis.FormData = OriginalFormData;
  }
});
