import { useCallback, useEffect, useRef, type RefObject } from 'react';
import {
  applyTensionToSpan,
  createViscousSpanState,
  stepViscousSpan,
  type SpanTarget,
  type ViscousSpringConfig,
} from './sticky-indicator';

export interface UseViscousIndicatorOptions {
  axis: 'x' | 'y';
  activeIndex: number;
  containerRef: RefObject<HTMLElement | null>;
  indicatorRefs: Array<RefObject<HTMLElement | null>>;
  /** Optional inset subtracted from both start and end on a secondary thumb (e.g. vertical accent rail). */
  insets?: number[];
  config?: ViscousSpringConfig;
}

/**
 * Drives one or more GPU-composited sliding indicators along a tab list using a
 * coupled dual-spring viscous physics loop (fast leading edge + softly lagging trailing
 * edge) plus zero-re-render scroll-tension pre-pull. Stops rAF completely once settled.
 */
export function useViscousIndicator({
  axis,
  activeIndex,
  containerRef,
  indicatorRefs,
  insets,
  config,
}: UseViscousIndicatorOptions) {
  const stateRef = useRef(createViscousSpanState());
  const baseTargetRef = useRef<SpanTarget | null>(null);
  const pullRef = useRef(0);
  const rafRef = useRef(0);
  const lastTimeRef = useRef(0);
  const activeIndexRef = useRef(activeIndex);
  const indicatorRefsRef = useRef(indicatorRefs);
  const insetsRef = useRef(insets);
  const configRef = useRef(config);

  activeIndexRef.current = activeIndex;
  indicatorRefsRef.current = indicatorRefs;
  insetsRef.current = insets;
  configRef.current = config;

  const paintSpan = useCallback(
    (start: number, end: number) => {
      const size = Math.max(4, end - start);
      const refs = indicatorRefsRef.current;
      const itemInsets = insetsRef.current;

      for (let i = 0; i < refs.length; i++) {
        const el = refs[i].current;
        if (!el) continue;
        const inset = itemInsets?.[i] ?? 0;
        const adjStart = start + inset;
        const adjSize = Math.max(4, size - inset * 2);
        el.style.opacity = '1';
        if (axis === 'x') {
          el.style.transform = `translate3d(${adjStart.toFixed(2)}px, 0, 0)`;
          el.style.width = `${adjSize.toFixed(2)}px`;
        } else {
          el.style.transform = `translate3d(0, ${adjStart.toFixed(2)}px, 0)`;
          el.style.height = `${adjSize.toFixed(2)}px`;
        }
      }
    },
    [axis],
  );

  const startLoop = useCallback(() => {
    if (rafRef.current) return;
    lastTimeRef.current = performance.now();

    const tick = (now: number) => {
      rafRef.current = 0;
      const base = baseTargetRef.current;
      if (!base) return;

      const dt = Math.min((now - lastTimeRef.current) / 1000, 1 / 24);
      lastTimeRef.current = now;

      const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
      const effectiveTarget = reduced
        ? base
        : applyTensionToSpan(base, pullRef.current);

      const { state, settled } = stepViscousSpan(
        stateRef.current,
        effectiveTarget,
        dt,
        configRef.current,
        reduced,
      );
      stateRef.current = state;
      paintSpan(state.start, state.end);

      if (!settled) {
        rafRef.current = requestAnimationFrame(tick);
      }
    };

    rafRef.current = requestAnimationFrame(tick);
  }, [paintSpan]);

  const measureActiveTab = useCallback(
    (snap = false) => {
      const container = containerRef.current;
      if (!container) return;
      const tabs = container.querySelectorAll<HTMLElement>('[role="tab"]');
      const targetEl = tabs[activeIndexRef.current];
      if (!targetEl) return;

      const containerRect = container.getBoundingClientRect();
      const tabRect = targetEl.getBoundingClientRect();

      const nextBase: SpanTarget =
        axis === 'x'
          ? {
              start: tabRect.left - containerRect.left,
              end: tabRect.right - containerRect.left,
            }
          : {
              start: tabRect.top - containerRect.top,
              end: tabRect.bottom - containerRect.top,
            };

      if (nextBase.end - nextBase.start < 1) return;
      baseTargetRef.current = nextBase;

      if (snap || !stateRef.current.initialized) {
        stateRef.current = createViscousSpanState(nextBase);
        paintSpan(nextBase.start, nextBase.end);
        return;
      }

      startLoop();
    },
    [axis, containerRef, paintSpan, startLoop],
  );

  // React to activeIndex changes
  useEffect(() => {
    measureActiveTab(false);
  }, [activeIndex, measureActiveTab]);

  // Re-measure cleanly on resize or webfont swap without jarring jumps
  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    const ro = new ResizeObserver(() => {
      measureActiveTab(true);
    });
    ro.observe(container);
    container.querySelectorAll<HTMLElement>('[role="tab"]').forEach((tab) => {
      ro.observe(tab);
    });

    let cancelled = false;
    document.fonts?.ready.then(() => {
      if (!cancelled) measureActiveTab(true);
    });

    return () => {
      cancelled = true;
      ro.disconnect();
      if (rafRef.current) {
        cancelAnimationFrame(rafRef.current);
        rafRef.current = 0;
      }
    };
  }, [containerRef, measureActiveTab]);

  // Imperative 60fps scroll-tension hook — updates spring target with zero React re-renders
  const setScrollPull = useCallback(
    (pullPx: number) => {
      if (Math.abs(pullRef.current - pullPx) < 0.08) return;
      pullRef.current = pullPx;
      if (baseTargetRef.current) {
        startLoop();
      }
    },
    [startLoop],
  );

  return { setScrollPull, remeasure: () => measureActiveTab(false) };
}
