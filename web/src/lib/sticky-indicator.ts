export interface SpanTarget {
  start: number;
  end: number;
}

export interface ViscousSpanState {
  start: number;
  end: number;
  vStart: number;
  vEnd: number;
  initialized: boolean;
}

export interface ViscousSpringConfig {
  /** Leading edge stiffness — launches briskly with smooth acceleration. */
  leadStiffness: number;
  leadDamping: number;
  /** Trailing edge stiffness — slightly softer for tactile viscous stretch & catch-up. */
  trailStiffness: number;
  trailDamping: number;
}

export const DEFAULT_VISCOUS_SPRING: ViscousSpringConfig = {
  leadStiffness: 350,
  leadDamping: 27,
  trailStiffness: 195,
  trailDamping: 23,
};

export function createViscousSpanState(initial?: SpanTarget): ViscousSpanState {
  if (!initial) {
    return { start: 0, end: 0, vStart: 0, vEnd: 0, initialized: false };
  }
  return {
    start: initial.start,
    end: initial.end,
    vStart: 0,
    vEnd: 0,
    initialized: true,
  };
}

function stepSingleSpring(
  pos: number,
  vel: number,
  target: number,
  stiffness: number,
  damping: number,
  dt: number,
): [number, number] {
  const force = (target - pos) * stiffness;
  const drag = -vel * damping;
  const nextVel = vel + (force + drag) * dt;
  const nextPos = pos + nextVel * dt;
  return [nextPos, nextVel];
}

/**
 * Advances a dual-edge viscous spring indicator by `dt` seconds.
 * The leading edge (in the direction of travel) uses a brisker spring while the
 * trailing edge lags slightly, creating an organic stretch-and-settle feel without
 * ever inverting (`end >= start + minSize`).
 */
export function stepViscousSpan(
  state: ViscousSpanState,
  target: SpanTarget,
  dt: number,
  config: ViscousSpringConfig = DEFAULT_VISCOUS_SPRING,
  reducedMotion = false,
): { state: ViscousSpanState; settled: boolean } {
  if (!state.initialized || reducedMotion) {
    return {
      state: {
        start: target.start,
        end: target.end,
        vStart: 0,
        vEnd: 0,
        initialized: true,
      },
      settled: true,
    };
  }

  const clampedDt = Math.min(Math.max(dt, 0.001), 1 / 30);
  const currentMid = (state.start + state.end) * 0.5;
  const targetMid = (target.start + target.end) * 0.5;
  const movingForward = targetMid >= currentMid;

  const startStiffness = movingForward
    ? config.trailStiffness
    : config.leadStiffness;
  const startDamping = movingForward ? config.trailDamping : config.leadDamping;
  const endStiffness = movingForward
    ? config.leadStiffness
    : config.trailStiffness;
  const endDamping = movingForward ? config.leadDamping : config.trailDamping;

  // Sub-step twice for rock-solid spring stability even at 60Hz/30Hz frames
  const halfDt = clampedDt * 0.5;
  let { start, end, vStart, vEnd } = state;

  for (let i = 0; i < 2; i++) {
    [start, vStart] = stepSingleSpring(
      start,
      vStart,
      target.start,
      startStiffness,
      startDamping,
      halfDt,
    );
    [end, vEnd] = stepSingleSpring(
      end,
      vEnd,
      target.end,
      endStiffness,
      endDamping,
      halfDt,
    );
  }

  // Prevent geometric collapse if springs ever cross on rapid reversal
  const minSpan = Math.min(8, Math.max(2, target.end - target.start));
  if (end < start + minSpan) {
    const mid = (start + end) * 0.5;
    start = mid - minSpan * 0.5;
    end = mid + minSpan * 0.5;
  }

  const posEps = 0.14;
  const velEps = 0.6;
  const settled =
    Math.abs(target.start - start) < posEps &&
    Math.abs(target.end - end) < posEps &&
    Math.abs(vStart) < velEps &&
    Math.abs(vEnd) < velEps;

  if (settled) {
    return {
      state: {
        start: target.start,
        end: target.end,
        vStart: 0,
        vEnd: 0,
        initialized: true,
      },
      settled: true,
    };
  }

  return {
    state: {
      start,
      end,
      vStart,
      vEnd,
      initialized: true,
    },
    settled: false,
  };
}

/**
 * Computes a subtle viscous pre-pull offset (in px) along the active axis as the user
 * scrolls toward the edge of the current sticky step, giving tactile magnetic resistance
 * right before snapping to the next/previous tab.
 */
export function computeScrollTensionPull(
  progress: number,
  activeIndex: number,
  stepCount: number,
  maxPullPx = 6.5,
): number {
  if (stepCount <= 1) return 0;
  const clamped = Math.min(1, Math.max(0, progress));
  const stepWidth = 1 / stepCount;
  const center = (activeIndex + 0.5) * stepWidth;
  // Normalized displacement in [-1, 1] relative to the current step's half-width
  const rawDelta = (clamped - center) / (stepWidth * 0.5);
  const clampedDelta = Math.min(1, Math.max(-1, rawDelta));

  // Don't pull outward past the first or last tab
  if (activeIndex === 0 && clampedDelta < 0) return 0;
  if (activeIndex >= stepCount - 1 && clampedDelta > 0) return 0;

  // Gentle deadzone around center + nonlinear cubic curve so tension builds right near the threshold
  const absD = Math.abs(clampedDelta);
  if (absD <= 0.15) return 0;
  const normalized = (absD - 0.15) / 0.85;
  const eased = Math.pow(normalized, 2.2);
  return Math.sign(clampedDelta) * eased * maxPullPx;
}

/**
 * Applies scroll-tension pull asymmetrically so the indicator stretches slightly in the
 * direction of upcoming motion while its back edge stays subtly anchored ("粘性预拉伸").
 */
export function applyTensionToSpan(base: SpanTarget, pullPx: number): SpanTarget {
  if (Math.abs(pullPx) < 0.05) return base;
  if (pullPx > 0) {
    return {
      start: base.start + pullPx * 0.22,
      end: base.end + pullPx,
    };
  }
  return {
    start: base.start + pullPx,
    end: base.end + pullPx * 0.22,
  };
}
