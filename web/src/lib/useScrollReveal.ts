import { useEffect, useRef } from 'react';

/**
 * Lightweight, compositor-only bidirectional scroll reveal.
 * Watches scroll direction on the active scroll container and gently glides
 * sections into focus whether entering from below (scrolling down) or from
 * above (scrolling up), without ever blocking or hijacking scroll momentum.
 */
export function useBidirectionalReveal<T extends HTMLElement>() {
  const ref = useRef<T>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el) return;

    const mq = window.matchMedia('(prefers-reduced-motion: reduce)');
    if (mq.matches) return;

    const scroller = el.closest('[data-particle-scroll-content]') as HTMLElement | null;
    let lastScrollTop = scroller ? scroller.scrollTop : window.scrollY;
    let lastDir: 1 | -1 = 1;

    const onScroll = () => {
      const current = scroller ? scroller.scrollTop : window.scrollY;
      if (current > lastScrollTop + 1) lastDir = 1;
      else if (current < lastScrollTop - 1) lastDir = -1;
      lastScrollTop = current;
    };

    const target = scroller ?? window;
    target.addEventListener('scroll', onScroll, { passive: true });

    let anim: Animation | null = null;
    let wasIntersecting = true;

    const io = new IntersectionObserver(
      (entries) => {
        const entry = entries[entries.length - 1];
        if (!entry) return;
        if (entry.isIntersecting && !wasIntersecting) {
          wasIntersecting = true;
          anim?.cancel();
          const fromY = lastDir > 0 ? 18 : -18;
          anim = el.animate(
            [
              { opacity: 0.78, transform: `translate3d(0, ${fromY}px, 0)` },
              { opacity: 1, transform: 'translate3d(0, 0, 0)' },
            ],
            {
              duration: 460,
              easing: 'cubic-bezier(0.16, 1, 0.3, 1)',
              fill: 'none',
            },
          );
        } else if (!entry.isIntersecting) {
          wasIntersecting = false;
        }
      },
      {
        root: scroller,
        threshold: 0.04,
      },
    );

    // Check initial intersection so first visible viewport never replays unnecessarily
    const rect = el.getBoundingClientRect();
    wasIntersecting = rect.top < window.innerHeight && rect.bottom > 0;
    io.observe(el);

    return () => {
      anim?.cancel();
      io.disconnect();
      target.removeEventListener('scroll', onScroll);
    };
  }, []);

  return ref;
}

/**
 * Smoothly scrolls to a section anchor inside the ParticleScroll container
 * without enabling global CSS `scroll-behavior: smooth` (which interferes with wheel/trackpad momentum).
 */
export function scrollToSectionId(id: string) {
  const target = document.getElementById(id);
  if (!target) return;
  const scroller = target.closest('[data-particle-scroll-content]') as HTMLElement | null;
  const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const headerOffset = 56;

  if (scroller) {
    const scrollerRect = scroller.getBoundingClientRect();
    const targetRect = target.getBoundingClientRect();
    const nextTop = Math.max(0, scroller.scrollTop + (targetRect.top - scrollerRect.top) - headerOffset);
    scroller.scrollTo({ top: nextTop, behavior: reduced ? 'auto' : 'smooth' });
  } else {
    target.scrollIntoView({ behavior: reduced ? 'auto' : 'smooth', block: 'start' });
  }
}
