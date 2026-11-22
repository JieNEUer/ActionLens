import { useEffect, useRef } from 'react';
import { computeStickyStepIndex } from './scroll-steps';

const pinned = '(min-width: 1024px) and (min-height: 760px) and (prefers-reduced-motion: no-preference)';

// A tab click changes only the selection. Subsequent document scroll steps
// advance from that selection, including when the reader reverses direction.
export function useScrollChapters(count: number, selected: number, onSelect: (index: number) => void) {
  const sectionRef = useRef<HTMLElement>(null);
  const selection = useRef(selected);
  const callback = useRef(onSelect);
  useEffect(() => {
    selection.current = selected;
    callback.current = onSelect;
  }, [selected, onSelect]);

  useEffect(() => {
    const section = sectionRef.current;
    if (!section) return;
    const media = matchMedia(pinned);
    let lastStep: number | null = null;
    let frame = 0;

    function update() {
      frame = 0;
      if (!section || !media.matches) {
        lastStep = null;
        return;
      }
      const rect = section.getBoundingClientRect();
      const { stepIndex, inPinnedZone } = computeStickyStepIndex(rect.top, rect.height, innerHeight, count);
      if (!inPinnedZone) {
        lastStep = null;
        return;
      }
      const next = lastStep === null ? stepIndex
        : Math.max(0, Math.min(count - 1, selection.current + stepIndex - lastStep));
      lastStep = stepIndex;
      if (next === selection.current) return;
      section.style.setProperty('--chapter-offset', next > selection.current ? '8px' : '-8px');
      selection.current = next;
      callback.current(next);
    }

    function schedule() {
      if (!frame) frame = requestAnimationFrame(update);
    }
    update();
    window.addEventListener('scroll', schedule, { passive: true });
    window.addEventListener('resize', schedule);
    media.addEventListener('change', schedule);
    return () => {
      cancelAnimationFrame(frame);
      window.removeEventListener('scroll', schedule);
      window.removeEventListener('resize', schedule);
      media.removeEventListener('change', schedule);
    };
  }, [count]);
  return sectionRef;
}
