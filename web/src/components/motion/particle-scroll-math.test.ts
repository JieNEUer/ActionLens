import test from 'node:test';
import assert from 'node:assert/strict';
import {
  DEFAULTS,
  computeEffectiveDensity,
  computeEffectiveGrainSize,
  computeRowTarget,
  resolveOptions,
  stepRowProgress,
  stepScrollPhysics,
} from './particle-scroll-math';

test('resolveOptions preserves explicit zero values and fills undefined with defaults', () => {
  const resolved = resolveOptions(DEFAULTS, {
    drift: 0,
    gravity: -0.5,
    point: undefined,
  });
  assert.equal(resolved.drift, 0);
  assert.equal(resolved.gravity, -0.5);
  assert.equal(resolved.point, DEFAULTS.point);
});

test('computeRowTarget returns 1 during reducedMotion, before introDone, or at rest', () => {
  const base = {
    docRowY: 880,
    viewportHeight: 900,
    scrollHeight: 4000,
    clientHeight: 900,
    scrollSmooth: 600,
    point: 0.78,
    band: 220,
    topInset: 56,
    bottomReveal: 1,
    topReveal: 0,
    reducedMotion: true,
    introDone: true,
  };

  assert.equal(computeRowTarget(base), 1);
  assert.equal(computeRowTarget({ ...base, reducedMotion: false, introDone: false }), 1);
  assert.equal(
    computeRowTarget({ ...base, reducedMotion: false, bottomReveal: 0, topReveal: 0 }),
    1,
  );
});

test('computeRowTarget smoothly dissolves bottom band during downward scroll and top band during upward scroll', () => {
  const base = {
    viewportHeight: 1000,
    scrollHeight: 5000,
    clientHeight: 1000,
    scrollSmooth: 1200,
    point: 0.78,
    band: 200,
    topInset: 56,
    reducedMotion: false,
    introDone: true,
  };

  // Downward scroll (bottomReveal = 1): bottom 200px [800..1000] transitions 1 -> 0
  assert.equal(
    computeRowTarget({ ...base, docRowY: 1200 + 500, bottomReveal: 1, topReveal: 0 }),
    1,
  );
  assert.equal(
    computeRowTarget({ ...base, docRowY: 1200 + 900, bottomReveal: 1, topReveal: 0 }),
    0.5,
  );
  assert.equal(
    computeRowTarget({ ...base, docRowY: 1200 + 1000, bottomReveal: 1, topReveal: 0 }),
    0,
  );

  // Upward scroll (topReveal = 1): sticky header [0..56) stays 1, band [56..256] transitions 0 -> 1
  assert.equal(
    computeRowTarget({ ...base, docRowY: 1200 + 30, bottomReveal: 0, topReveal: 1 }),
    1,
  );
  assert.equal(
    computeRowTarget({ ...base, docRowY: 1200 + 56, bottomReveal: 0, topReveal: 1 }),
    0,
  );
  assert.equal(
    computeRowTarget({ ...base, docRowY: 1200 + 156, bottomReveal: 0, topReveal: 1 }),
    0.5,
  );
  assert.equal(
    computeRowTarget({ ...base, docRowY: 1200 + 400, bottomReveal: 0, topReveal: 1 }),
    1,
  );
});

test('computeRowTarget closes bottom band near page end and top band near page top', () => {
  const maxScroll = 3100;
  const targetAtFooter = computeRowTarget({
    docRowY: 3980,
    viewportHeight: 900,
    scrollHeight: 4000,
    clientHeight: 900,
    scrollSmooth: maxScroll,
    point: 0.78,
    band: 220,
    topInset: 56,
    bottomReveal: 1,
    topReveal: 0,
    reducedMotion: false,
    introDone: true,
  });
  assert.equal(targetAtFooter, 1);

  const targetAtHeroTop = computeRowTarget({
    docRowY: 80,
    viewportHeight: 900,
    scrollHeight: 4000,
    clientHeight: 900,
    scrollSmooth: 0,
    point: 0.78,
    band: 220,
    topInset: 56,
    bottomReveal: 0,
    topReveal: 1,
    reducedMotion: false,
    introDone: true,
  });
  assert.equal(targetAtHeroTop, 1);
});

test('stepRowProgress reports exact [first, last] unassembled row slice for upward and downward bands', () => {
  const initial = stepRowProgress({
    rowProgress: new Float32Array(0),
    rowWindow: new Float32Array(0),
    dt: 0.016,
    density: 10,
    winStart: 100,
    winLen: 92,
    viewportHeight: 900,
    scrollHeight: 4000,
    clientHeight: 900,
    scrollSmooth: 1000,
    point: 0.78,
    band: 200,
    topInset: 56,
    bottomReveal: 0,
    topReveal: 0,
    settle: 0.4,
    reducedMotion: false,
    introDone: true,
  });

  assert.equal(initial.rowsAssembled, true);
  assert.equal(initial.firstUnassembledLocalRow, 92);
  assert.equal(initial.lastUnassembledLocalRow, -1);

  // Scrolling UP activates only the top band below the 56px header (rows ~6..26)
  const upStep = stepRowProgress({
    rowProgress: initial.rowProgress,
    rowWindow: initial.rowWindow,
    dt: 0.1,
    density: 10,
    winStart: 100,
    winLen: 92,
    viewportHeight: 900,
    scrollHeight: 4000,
    clientHeight: 900,
    scrollSmooth: 1000,
    point: 0.78,
    band: 200,
    topInset: 56,
    bottomReveal: 0,
    topReveal: 1,
    settle: 0.4,
    reducedMotion: false,
    introDone: true,
  });

  assert.equal(upStep.rowsAssembled, false);
  assert.equal(upStep.rowsAnimating, true);
  assert.ok(upStep.firstUnassembledLocalRow >= 5 && upStep.firstUnassembledLocalRow <= 7);
  assert.ok(upStep.lastUnassembledLocalRow >= 24 && upStep.lastUnassembledLocalRow <= 28);
});

test('stepScrollPhysics activates bottomReveal on scroll down, topReveal on scroll up, and decays to idle', () => {
  const down = stepScrollPhysics(
    {
      scrollSmooth: 0,
      lastScrollTop: 0,
      lag: 0,
      bottomReveal: 0,
      topReveal: 0,
      direction: 0,
      introDone: false,
      introWait: 0,
    },
    180,
    1 / 60,
    0.16,
    false,
    true,
  );

  assert.equal(down.introDone, true);
  assert.equal(down.direction, 1);
  assert.ok(down.bottomReveal > 0.5);
  assert.equal(down.topReveal, 0);

  const up = stepScrollPhysics(down, 60, 1 / 60, 0.14, false, true);
  assert.equal(up.direction, -1);
  assert.ok(up.topReveal > 0.5);
  assert.equal(up.bottomReveal, 0);

  // Coasting without scroll input decays reveals cleanly to 0
  let settled = up;
  for (let i = 0; i < 80; i++) {
    settled = stepScrollPhysics(settled, 60, 1 / 30, 0.14, false, true);
  }
  assert.equal(settled.bottomReveal, 0);
  assert.equal(settled.topReveal, 0);
  assert.equal(settled.direction, 0);
  assert.equal(settled.lag, 0);

  // While a sticky runway is pinned on screen, scrolling does not open particle bands
  const pinned = stepScrollPhysics(settled, 420, 1 / 60, 0.14, false, true, true);
  assert.equal(pinned.bottomReveal, 0);
  assert.equal(pinned.topReveal, 0);
});

test('computeEffectiveDensity keeps hardware density fine and caps software GL cell count', () => {
  const hw = computeEffectiveDensity(2.4, 1440, 900, false);
  const sw = computeEffectiveDensity(2.4, 1440, 900, true);
  assert.equal(hw, 2.4);
  assert.ok(sw >= 6 && sw < 9.5);
});

test('computeEffectiveGrainSize scales proportionally when effective density widens', () => {
  assert.equal(computeEffectiveGrainSize(1.25, 2, 2), 1.25);
  const scaled = computeEffectiveGrainSize(1.25, 2, 3.4);
  assert.ok(scaled > 1.25 && scaled <= 1.25 * 1.45 + 1e-6);
});
