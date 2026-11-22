export interface ParticleScrollOptions {
  /** Viewport fraction of the formation line. Used as a baseline for transition reach. */
  point?: number;
  /** Maximum height in CSS pixels of the transition band where particles progressively reassemble. */
  band?: number;
  /** Top inset in CSS pixels (e.g. sticky header height) kept completely sharp during upward scroll. */
  topInset?: number;
  /** Grain spacing in CSS pixels. Smaller values mean finer, denser sand. */
  density?: number;
  /** Size of fully scattered dust grains in CSS pixels. Grains grow to cover their cell as they land. */
  size?: number;
  /** Maximum distance in CSS pixels particles scatter from their home position. */
  spread?: number;
  /** Vertical bias of the scattered cloud (-1 to 1). Flips automatically on upward scroll. */
  gravity?: number;
  /** Idle float speed of scattered particles (0 to 1). 0 freezes the cloud. */
  drift?: number;
  /** Sideways arc in CSS pixels particles take while flying home. */
  swirl?: number;
  /** Per-particle randomness of reassembly timing (0 to 1). */
  stagger?: number;
  /** Opacity of fully scattered particles (0 to 1). */
  fade?: number;
  /** Seconds a row of dust takes to condense into the page once the reveal reaches it. */
  settle?: number;
  /** Seconds the damped scroll takes to catch up with the real scroll. Higher feels more fluid. */
  smoothing?: number;
}

export const DEFAULTS: Required<ParticleScrollOptions> = {
  point: 0.78,
  band: 200,
  topInset: 56,
  density: 2.4,
  size: 1.35,
  spread: 155,
  gravity: 0.32,
  drift: 0.65,
  swirl: 44,
  stagger: 0.65,
  fade: 0.85,
  settle: 0.32,
  smoothing: 0.14,
};

export function resolveOptions<T extends object>(
  defaults: T,
  options: Partial<T>,
): Partial<T> {
  const resolved: Partial<T> = {};
  for (const key of Object.keys(options) as (keyof T)[]) {
    const value = options[key];
    resolved[key] = value === undefined ? defaults[key] : value;
  }
  return resolved;
}

export interface RowTargetParams {
  docRowY: number;
  viewportHeight: number;
  scrollHeight: number;
  clientHeight: number;
  scrollSmooth: number;
  point: number;
  band: number;
  topInset?: number;
  bottomReveal?: number;
  topReveal?: number;
  reducedMotion: boolean;
  introDone: boolean;
}

/**
 * Computes bidirectional target progress (0 = scattered cloud, 1 = assembled pixel)
 * for a document row.
 *
 * - Scrolling DOWN opens the bottom condensation band (`bottomReveal > 0`).
 * - Scrolling UP opens the top condensation band below `topInset` (`topReveal > 0`).
 * - At rest (both reveals decayed to 0), every visible row targets 1.0 so the DOM
 *   stays 100% crisp and the WebGL2 loop goes completely idle.
 */
export function computeRowTarget(params: RowTargetParams): number {
  const {
    docRowY,
    viewportHeight,
    scrollHeight,
    clientHeight,
    scrollSmooth,
    band,
    topInset = 56,
    bottomReveal = 0,
    topReveal = 0,
    reducedMotion,
    introDone,
  } = params;

  if (reducedMotion || !introDone) return 1;

  const h = Math.max(viewportHeight, 1);
  const safeBand = Math.max(band, 1);
  const maxScroll = Math.max(0, scrollHeight - clientHeight);
  if (maxScroll <= 1) return 1;

  const vy = docRowY - scrollSmooth;

  // Never dissolve the sticky TopBar region at the very top of the viewport.
  if (vy < topInset) return 1;

  let target = 1;

  // 1. Bottom edge condensation band (scrolling down)
  if (bottomReveal > 0.005) {
    const endP = Math.min(
      Math.max((scrollSmooth - (maxScroll - h * 0.42)) / (h * 0.42), 0),
      1,
    );
    const effBottomBand = safeBand * Math.min(1, bottomReveal) * (1 - endP * endP);
    if (effBottomBand > 1) {
      const bottomLine = h - effBottomBand;
      if (vy > bottomLine) {
        const bottomT = Math.min(Math.max((h - vy) / effBottomBand, 0), 1);
        target = Math.min(target, bottomT);
      }
    }
  }

  // 2. Top edge condensation band (scrolling up)
  if (topReveal > 0.005) {
    const startP = Math.min(
      Math.max(1 - scrollSmooth / (h * 0.42), 0),
      1,
    );
    const effTopBand = safeBand * Math.min(1, topReveal) * (1 - startP * startP);
    if (effTopBand > 1) {
      const topLimit = topInset + effTopBand;
      if (vy < topLimit) {
        const topT = Math.min(Math.max((vy - topInset) / effTopBand, 0), 1);
        target = Math.min(target, topT);
      }
    }
  }

  return target;
}

export interface StepRowsInput {
  rowProgress: Float32Array<ArrayBuffer>;
  rowWindow: Float32Array<ArrayBuffer>;
  dt: number;
  density: number;
  winStart: number;
  winLen: number;
  viewportHeight: number;
  scrollHeight: number;
  clientHeight: number;
  scrollSmooth: number;
  point: number;
  band: number;
  topInset?: number;
  bottomReveal: number;
  topReveal: number;
  settle: number;
  reducedMotion: boolean;
  introDone: boolean;
  /** Accelerate row re-assembly while a sticky runway section is pinned. */
  fastSettle?: boolean;
}

export interface StepRowsResult {
  rowProgress: Float32Array<ArrayBuffer>;
  rowWindow: Float32Array<ArrayBuffer>;
  rowsAnimating: boolean;
  rowsAssembled: boolean;
  firstUnassembledLocalRow: number;
  lastUnassembledLocalRow: number;
}

export function stepRowProgress(input: StepRowsInput): StepRowsResult {
  const {
    dt,
    density,
    winStart,
    winLen,
    viewportHeight,
    scrollHeight,
    clientHeight,
    scrollSmooth,
    point,
    band,
    topInset = 56,
    bottomReveal,
    topReveal,
    settle,
    reducedMotion,
    introDone,
    fastSettle = false,
  } = input;

  const docRows = Math.max(1, Math.ceil(scrollHeight / density));
  let rowProgress = input.rowProgress;
  if (rowProgress.length !== docRows) {
    const next = new Float32Array(docRows);
    next.fill(1);
    rowProgress = next;
  }

  let rowWindow = input.rowWindow;
  if (rowWindow.length !== winLen) {
    rowWindow = new Float32Array(winLen);
  }

  let rowsAnimating = false;
  let minP = 1;
  const safeSettle = Math.max(settle, 0.05);
  const assembleTime = fastSettle ? Math.max(0.05, safeSettle * 0.24) : safeSettle;

  // Only iterate visible window + small buffer (O(winLen) instead of O(docRows)!)
  const loopFrom = Math.max(0, winStart - 6);
  const loopTo = Math.min(docRows, winStart + winLen + 6);

  for (let i = loopFrom; i < loopTo; i++) {
    const target = computeRowTarget({
      docRowY: (i + 0.5) * density,
      viewportHeight,
      scrollHeight,
      clientHeight,
      scrollSmooth,
      point,
      band,
      topInset,
      bottomReveal,
      topReveal,
      reducedMotion,
      introDone,
    });
    let p = rowProgress[i];
    const inWin = i >= winStart && i < winStart + winLen;
    if (p !== target) {
      if (reducedMotion || !inWin) {
        p = target;
      } else {
        if (p < target) p = Math.min(p + dt / assembleTime, target);
        else p = Math.max(p - dt / (safeSettle * 0.45), target);
        if (p !== target) rowsAnimating = true;
      }
      rowProgress[i] = p;
    }
    if (inWin && p < minP) minP = p;
  }

  const rowsAssembled = minP >= 0.9995;
  rowWindow.fill(1);
  const from = Math.min(Math.max(winStart, 0), docRows);
  const to = Math.min(winStart + winLen, docRows);
  if (to > from) {
    rowWindow.set(rowProgress.subarray(from, to), from - winStart);
  }

  let firstUnassembledLocalRow = winLen;
  let lastUnassembledLocalRow = -1;
  for (let r = 0; r < winLen; r++) {
    if (rowWindow[r] < 0.9995) {
      if (firstUnassembledLocalRow === winLen) firstUnassembledLocalRow = r;
      lastUnassembledLocalRow = r;
    }
  }

  return {
    rowProgress,
    rowWindow,
    rowsAnimating,
    rowsAssembled,
    firstUnassembledLocalRow,
    lastUnassembledLocalRow,
  };
}

export interface ScrollPhysicsState {
  scrollSmooth: number;
  lastScrollTop: number;
  lag: number;
  bottomReveal: number;
  topReveal: number;
  direction: -1 | 0 | 1;
  introDone: boolean;
  introWait: number;
}

export function stepScrollPhysics(
  state: ScrollPhysicsState,
  scrollTop: number,
  delta: number,
  smoothing: number,
  reducedMotion: boolean,
  introReady: boolean,
  stickyPinned = false,
): ScrollPhysicsState {
  const scrollDelta = scrollTop - state.lastScrollTop;

  let lag = stickyPinned ? state.lag * Math.exp(-delta / 0.1) : state.lag + scrollDelta;
  lag *= Math.exp(-delta / 0.18);
  lag = Math.min(Math.max(lag, -320), 320);
  if (reducedMotion || Math.abs(lag) < 0.1) lag = 0;

  let bottomReveal = state.bottomReveal;
  let topReveal = state.topReveal;
  let direction = state.direction;

  if (reducedMotion) {
    bottomReveal = 0;
    topReveal = 0;
    direction = 0;
  } else if (stickyPinned) {
    // Promptly close particle edges while a sticky runway section is pinned in place
    // so stationary cards never dissolve or drift through particles during internal stepping.
    const closeDecay = Math.exp(-delta / 0.042);
    bottomReveal *= closeDecay;
    topReveal *= closeDecay;
  } else if (scrollDelta > 0.35) {
    // Active downward scroll opens the bottom condensation band and closes top band immediately
    // so reversing direction never spans the entire viewport.
    const boost = Math.min(1, scrollDelta / 42) * 0.78 + 0.22;
    bottomReveal = Math.min(1, Math.max(bottomReveal, boost));
    topReveal = 0;
    direction = 1;
  } else if (scrollDelta < -0.35) {
    // Active upward scroll opens the top condensation band and closes bottom band immediately
    const boost = Math.min(1, -scrollDelta / 42) * 0.78 + 0.22;
    topReveal = Math.min(1, Math.max(topReveal, boost));
    bottomReveal = 0;
    direction = -1;
  } else {
    // Smoothly condense and settle back to 0 when scrolling stops
    const decay = Math.exp(-delta / 0.19);
    bottomReveal *= decay;
    topReveal *= decay;
  }

  if (bottomReveal < 0.015) bottomReveal = 0;
  if (topReveal < 0.015) topReveal = 0;
  if (bottomReveal === 0 && topReveal === 0) direction = 0;

  let introDone = state.introDone;
  let introWait = state.introWait;
  if (!introDone) {
    if (reducedMotion || scrollTop > 2) {
      introDone = true;
    } else if (introReady) {
      introWait += delta;
      if (introWait >= 0.4) introDone = true;
    }
  }

  const k =
    reducedMotion || smoothing <= 0
      ? 1
      : 1 - Math.exp(-delta / Math.max(smoothing, 1e-4));
  let scrollSmooth = state.scrollSmooth + (scrollTop - state.scrollSmooth) * k;
  if (Math.abs(scrollTop - scrollSmooth) < 0.5) scrollSmooth = scrollTop;

  return {
    scrollSmooth,
    lastScrollTop: scrollTop,
    lag,
    bottomReveal,
    topReveal,
    direction,
    introDone,
    introWait,
  };
}

export function computeEffectiveDensity(
  configDensity: number,
  width: number,
  height: number,
  isSoftwareRenderer: boolean,
): number {
  const maxCells = isSoftwareRenderer ? 18000 : 600000;
  const floorDensity = isSoftwareRenderer
    ? Math.max(configDensity, 6)
    : Math.max(configDensity, 1.8);
  return Math.max(
    floorDensity,
    Math.sqrt((Math.max(width, 1) * Math.max(height, 1)) / maxCells),
  );
}

export function computeEffectiveGrainSize(
  configSize: number,
  configDensity: number,
  effectiveDensity: number,
): number {
  const baseSize = Math.max(configSize, 0.5);
  const ratio = effectiveDensity / Math.max(configDensity, 1);
  return baseSize * Math.min(Math.max(ratio, 1), 1.45);
}
