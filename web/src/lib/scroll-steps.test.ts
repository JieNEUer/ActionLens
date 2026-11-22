import test from 'node:test';
import assert from 'node:assert/strict';
import {
  computeStepTargetScrollTop,
  computeStickyStepIndex,
  inferLanguageFromFilename,
  resolveStepWithHysteresis,
  sliceTokens,
  tokenizeCode,
} from './scroll-steps';

test('computeStickyStepIndex maps runway scroll smoothly across 4 steps', () => {
  const vh = 900;
  const header = 56;
  const pinnedH = vh - header; // 844
  const sectionH = pinnedH + 2000; // travel = 2000

  assert.equal(computeStickyStepIndex(100, sectionH, vh, 4, header).stepIndex, 0);
  assert.equal(computeStickyStepIndex(56, sectionH, vh, 4, header).stepIndex, 0);
  assert.equal(computeStickyStepIndex(56 - 600, sectionH, vh, 4, header).stepIndex, 1);
  assert.equal(computeStickyStepIndex(56 - 1100, sectionH, vh, 4, header).stepIndex, 2);
  assert.equal(computeStickyStepIndex(56 - 1800, sectionH, vh, 4, header).stepIndex, 3);
  assert.equal(computeStickyStepIndex(56 - 2400, sectionH, vh, 4, header).stepIndex, 3);
});

test('resolveStepWithHysteresis dampens tiny boundary bounce while switching cleanly on deliberate scroll', () => {
  // 4 steps -> boundary between 0 and 1 is at progress = 0.25 (scaled = 1.0)
  // Barely crossing to 0.255 (scaled = 1.02) stays on 0 within 0.04 hysteresis
  assert.equal(resolveStepWithHysteresis(0, 0.255, 4, 0.04), 0);
  // Crossing past 1.04 switches cleanly to 1
  assert.equal(resolveStepWithHysteresis(0, 0.27, 4, 0.04), 1);
  // Slight bounce back to 0.245 (scaled = 0.98) stays on 1
  assert.equal(resolveStepWithHysteresis(1, 0.245, 4, 0.04), 1);
  // Deliberate upward scroll below 0.96 switches cleanly back to 0
  assert.equal(resolveStepWithHysteresis(1, 0.23, 4, 0.04), 0);
  // Fast jump skips multiple steps immediately
  assert.equal(resolveStepWithHysteresis(0, 0.85, 4, 0.04), 3);
});

test('computeStickyStepIndex returns step 0 and unpinned when section is not taller than viewport', () => {
  const res = computeStickyStepIndex(-120, 700, 900, 4, 56);
  assert.equal(res.stepIndex, 0);
  assert.equal(res.inPinnedZone, false);
});

test('computeStepTargetScrollTop round-trips back to the requested stepIndex', () => {
  const vh = 900;
  const header = 56;
  const sectionDocTop = 1000;
  const sectionH = 3000;
  const stepCount = 5;

  for (let step = 0; step < stepCount; step++) {
    const targetScrollTop = computeStepTargetScrollTop(
      0,
      sectionDocTop,
      sectionH,
      vh,
      step,
      stepCount,
      header,
    );
    const simulatedSectionTop = sectionDocTop - targetScrollTop;
    const computed = computeStickyStepIndex(
      simulatedSectionTop,
      sectionH,
      vh,
      stepCount,
      header,
    );
    assert.equal(computed.stepIndex, step);
  }
});

test('tokenizeCode highlights Python decorators, keywords, types, functions, params, strings, and numbers accurately', () => {
  const tokens = tokenizeCode('@lens.tool(max_bytes=1000)\ndef fetch(url: str) -> ActionLens:\n    return "ok"', 'python');
  assert.ok(tokens.some((t) => t.type === 'decorator' && t.text === '@lens.tool'));
  assert.ok(tokens.some((t) => t.type === 'param' && t.text === 'max_bytes'));
  assert.ok(tokens.some((t) => t.type === 'number' && t.text === '1000'));
  assert.ok(tokens.some((t) => t.type === 'keyword' && t.text === 'def'));
  assert.ok(tokens.some((t) => t.type === 'function' && t.text === 'fetch'));
  assert.ok(tokens.some((t) => t.type === 'type' && t.text === 'str'));
  assert.ok(tokens.some((t) => t.type === 'type' && t.text === 'ActionLens'));
  assert.ok(tokens.some((t) => t.type === 'keyword' && t.text === 'return'));
  assert.ok(tokens.some((t) => t.type === 'string' && t.text === '"ok"'));
});

test('tokenizeCode distinguishes JSON keys, string values, booleans, and numbers', () => {
  const tokens = tokenizeCode('{"status": "UNCERTAIN", "retry": false, "token": 31}', 'json');
  assert.ok(tokens.some((t) => t.type === 'key' && t.text === '"status"'));
  assert.ok(tokens.some((t) => t.type === 'string' && t.text === '"UNCERTAIN"'));
  assert.ok(tokens.some((t) => t.type === 'boolean' && t.text === 'false'));
  assert.ok(tokens.some((t) => t.type === 'number' && t.text === '31'));
});

test('sliceTokens preserves exact character count across token boundaries', () => {
  const tokens = tokenizeCode('from actionlens import ActionLens', 'python');
  const sliced = sliceTokens(tokens, 10);
  assert.equal(sliced.map((t) => t.text).join(''), 'from actio');
  assert.equal(inferLanguageFromFilename('terminal.sh'), 'bash');
  assert.equal(inferLanguageFromFilename('quickstart.py'), 'python');
});
