import { useEffect, useRef } from 'react';

/**
 * Smoothly animates a container's height whenever its inner content changes height,
 * eliminating abrupt vertical snapping between variable-length code blocks or JSON payloads.
 * Measures synchronously on first mount (no initial jump) and enables CSS height easing
 * after the first frame.
 */
export function useSmoothHeight<
  Outer extends HTMLElement = HTMLDivElement,
  Inner extends HTMLElement = HTMLDivElement,
>() {
  const outerRef = useRef<Outer>(null);
  const innerRef = useRef<Inner>(null);

  useEffect(() => {
    const outer = outerRef.current;
    const inner = innerRef.current;
    if (!outer || !inner) return;

    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    let primed = false;
    let raf = 0;

    const syncHeight = () => {
      const next = Math.ceil(inner.getBoundingClientRect().height);
      if (next <= 0) return;

      if (!primed || reduced) {
        outer.style.transition = 'none';
        outer.style.height = `${next}px`;
        if (!primed && !reduced) {
          // Force layout flush once, then enable smooth viscous height easing for subsequent swaps
          raf = requestAnimationFrame(() => {
            raf = 0;
            outer.style.transition =
              'height 380ms cubic-bezier(0.22, 1, 0.36, 1)';
            primed = true;
          });
        } else {
          primed = true;
        }
        return;
      }

      outer.style.height = `${next}px`;
    };

    syncHeight();

    const ro = new ResizeObserver(syncHeight);
    ro.observe(inner);

    return () => {
      ro.disconnect();
      if (raf) cancelAnimationFrame(raf);
      outer.style.height = '';
      outer.style.transition = '';
    };
  }, []);

  return { outerRef, innerRef };
}
