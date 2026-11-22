import assert from 'node:assert/strict';
import test from 'node:test';
import {
  applyTensionToSpan,
  computeScrollTensionPull,
  createViscousSpanState,
  stepViscousSpan,
} from './sticky-indicator';

test('stepViscousSpan stretches forward with faster leading edge and settles cleanly', () => {
  let state = createViscousSpanState({ start: 0, end: 80 });
  const target = { start: 160, end: 240 };

  let maxSpanSeen = 80;
  let settled = false;
  for (let i = 0; i < 120; i++) {
    const res = stepViscousSpan(state, target, 1 / 60);
    state = res.state;
    const span = state.end - state.start;
    if (span > maxSpanSeen) maxSpanSeen = span;
    if (res.settled) {
      settled = true;
      break;
    }
  }

  // Leading edge accelerates ahead of trailing edge for visible viscous stretch
  assert.ok(maxSpanSeen > 92, `expected elastic stretch > 92px, got ${maxSpanSeen}`);
  assert.equal(settled, true);
  assert.equal(state.start, 160);
  assert.equal(state.end, 240);
});

test('stepViscousSpan is symmetrical in reverse direction and snaps in reducedMotion', () => {
  let state = createViscousSpanState({ start: 200, end: 260 });
  const target = { start: 40, end: 100 };

  let maxSpanSeen = 60;
  for (let i = 0; i < 30; i++) {
    state = stepViscousSpan(state, target, 1 / 60).state;
    maxSpanSeen = Math.max(maxSpanSeen, state.end - state.start);
  }
  assert.ok(maxSpanSeen > 70, `expected reverse stretch > 70px, got ${maxSpanSeen}`);

  const reduced = stepViscousSpan(state, target, 1 / 60, undefined, true);
  assert.equal(reduced.settled, true);
  assert.equal(reduced.state.start, 40);
  assert.equal(reduced.state.end, 100);
});

test('computeScrollTensionPull stays calm near center, pulls near boundary, and clamps at ends', () => {
  // Center of step 1 (out of 4: range [0.25, 0.5], center 0.375)
  assert.equal(computeScrollTensionPull(0.375, 1, 4, 6), 0);

  // Near forward edge of step 1 -> positive pull toward step 2
  const forwardPull = computeScrollTensionPull(0.49, 1, 4, 6);
  assert.ok(forwardPull > 3.5 && forwardPull <= 6);

  // Near backward edge of step 1 -> negative pull toward step 0
  const backPull = computeScrollTensionPull(0.26, 1, 4, 6);
  assert.ok(backPull < -3.5 && backPull >= -6);

  // Never pulls past first or last tab outer boundary
  assert.equal(computeScrollTensionPull(0.0, 0, 4, 6), 0);
  assert.equal(computeScrollTensionPull(1.0, 3, 4, 6), 0);
});

test('applyTensionToSpan stretches leading edge more than anchored trailing edge', () => {
  const base = { start: 100, end: 180 };
  const forward = applyTensionToSpan(base, 6);
  assert.ok(forward.end - base.end > forward.start - base.start);
  assert.ok(forward.end - forward.start > base.end - base.start);

  const backward = applyTensionToSpan(base, -6);
  assert.ok(base.start - backward.start > base.end - backward.end);
  assert.ok(backward.end - backward.start > base.end - base.start);
});
