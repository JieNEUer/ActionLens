import { useEffect, useMemo, useRef, useState } from 'react';
import type { SiteContent } from '../data/content';
import { useBidirectionalReveal } from '../lib/useScrollReveal';
import { useViscousIndicator } from '../lib/useViscousIndicator';
import { TypewriterCode } from './motion/TypewriterCode';

export interface ArchitecturePlaneProps {
  content: SiteContent['architecture'];
  theme: 'dark' | 'light';
}

export function ArchitecturePlane({ content }: ArchitecturePlaneProps) {
  const [activeIndex, setActiveIndex] = useState(0);
  const sectionRef = useRef<HTMLElement>(null);
  const chapterRefs = useRef<Array<HTMLElement | null>>([]);
  const railListRef = useRef<HTMLDivElement>(null);
  const railSliderRef = useRef<HTMLDivElement>(null);
  const revealRef = useBidirectionalReveal<HTMLDivElement>();

  const indicatorRefs = useMemo(() => [railSliderRef], []);
  useViscousIndicator({
    axis: 'y',
    activeIndex,
    containerRef: railListRef,
    indicatorRefs,
  });

  // Bidirectional scroll-spy scoped to the active scroll container
  useEffect(() => {
    const section = sectionRef.current;
    const nodes = chapterRefs.current.filter(Boolean) as HTMLElement[];
    if (!section || nodes.length === 0) return;

    const scroller = section.closest('[data-particle-scroll-content]') as HTMLElement | null;

    const io = new IntersectionObserver(
      (entries) => {
        for (const entry of entries) {
          if (entry.isIntersecting) {
            const idx = Number(entry.target.getAttribute('data-layer-index'));
            if (!Number.isNaN(idx)) {
              setActiveIndex(idx);
            }
          }
        }
      },
      { root: scroller, rootMargin: '-34% 0px -46% 0px', threshold: 0.05 },
    );

    nodes.forEach((node) => io.observe(node));
    return () => io.disconnect();
  }, [content.layers.length]);

  const activeLayer = content.layers[activeIndex] ?? content.layers[0];

  const scrollToLayer = (idx: number) => {
    setActiveIndex(idx);
    const target = chapterRefs.current[idx];
    if (!target) return;
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    const scroller = sectionRef.current?.closest(
      '[data-particle-scroll-content]',
    ) as HTMLElement | null;
    if (scroller) {
      const sRect = scroller.getBoundingClientRect();
      const tRect = target.getBoundingClientRect();
      const centeredTop =
        scroller.scrollTop +
        (tRect.top - sRect.top) -
        (sRect.height - tRect.height) * 0.45;
      scroller.scrollTo({
        top: Math.max(0, centeredTop),
        behavior: reduced ? 'auto' : 'smooth',
      });
    } else {
      target.scrollIntoView({ behavior: reduced ? 'auto' : 'smooth', block: 'center' });
    }
  };

  return (
    <section
      id="architecture"
      ref={sectionRef}
      className="relative scroll-mt-14 border-t border-[var(--al-hairline)] py-24 sm:py-32"
    >
      <div ref={revealRef} className="mx-auto max-w-6xl px-5 sm:px-8">
        <div className="max-w-xl">
          <h2 className="al-headline text-3xl font-medium leading-tight text-[var(--al-ink)] sm:text-[2.35rem]">
            {content.title}
          </h2>
        </div>

        {/* Zero nested cards: Swiss Sticky Index Rail directly on canvas beside editorial chapters */}
        <div className="mt-16 grid grid-cols-1 items-start gap-12 lg:grid-cols-12 lg:gap-16">
          {/* Left: Swiss Sticky Index Rail + hairline-divided live code excerpt */}
          <div className="lg:sticky lg:top-24 lg:col-span-5">
            <div className="font-mono text-[11px] uppercase tracking-wider text-[var(--al-ink-subtle)]">
              Optical Governance Plane
            </div>

            {/* 1px vertical architectural track + viscous 2px Optical Cobalt active slider */}
            <div className="relative mt-5 border-l border-[var(--al-hairline)]">
              <div
                ref={railSliderRef}
                data-testid="architecture-viscous-rail"
                aria-hidden="true"
                className="pointer-events-none absolute -left-[1.5px] top-0 w-[2px] bg-[var(--al-accent)] opacity-0 will-change-transform"
                style={{ height: 40 }}
              />

              <div
                ref={railListRef}
                role="tablist"
                aria-label="ActionLens architecture layers"
                className="relative flex flex-col"
              >
                {content.layers.map((layer, idx) => {
                  const isActive = idx === activeIndex;
                  return (
                    <button
                      key={layer.id}
                      type="button"
                      role="tab"
                      aria-selected={isActive}
                      onClick={() => scrollToLayer(idx)}
                      className={`al-press relative flex w-full items-baseline gap-3.5 py-2.5 pl-5 pr-2 text-left transition-colors duration-150 ${
                        isActive
                          ? 'text-[var(--al-ink)]'
                          : 'text-[var(--al-ink-muted)] hover:text-[var(--al-ink)]'
                      }`}
                    >
                      <span
                        className={`font-mono text-[11px] tabular-nums transition-colors duration-150 ${
                          isActive
                            ? 'text-[var(--al-accent)]'
                            : 'text-[var(--al-ink-subtle)]'
                        }`}
                      >
                        {layer.num}
                      </span>
                      <span className={`text-sm ${isActive ? 'font-medium' : 'font-normal'}`}>
                        {layer.title}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Synchronized live code excerpt separated ONLY by a 1px top hairline (zero nested card box) */}
            <div className="mt-7 border-t border-[var(--al-hairline)] pt-5">
              <div className="al-scroll overflow-x-auto overscroll-x-contain">
                <TypewriterCode
                  code={activeLayer.snippet}
                  language={activeLayer.id === 'evidence' ? 'bash' : 'python'}
                  streamKey={activeLayer.id}
                  durationMs={420}
                  wrap
                  className="text-[12px] leading-[1.74]"
                />
              </div>
            </div>
          </div>

          {/* Right: unboxed scrolling editorial chapters with high-contrast slash-separated stack tags */}
          <div className="space-y-16 lg:col-span-7 lg:space-y-24 lg:py-2">
            {content.layers.map((layer, idx) => {
              const isActive = idx === activeIndex;
              const stackTokens = layer.subtitle.split(' · ');
              return (
                <article
                  key={layer.id}
                  ref={(el) => {
                    chapterRefs.current[idx] = el;
                  }}
                  data-layer-index={idx}
                  onClick={() => setActiveIndex(idx)}
                  className={`cursor-pointer border-t border-[var(--al-hairline-subtle)] pt-6 transition-opacity duration-200 first:border-t-0 first:pt-0 ${
                    isActive ? 'opacity-100' : 'opacity-50 hover:opacity-85'
                  }`}
                >
                  <div className="flex items-baseline gap-3">
                    <span className="font-mono text-xs font-medium text-[var(--al-accent)] tabular-nums">
                      {layer.num}
                    </span>
                    <h3 className="al-display text-2xl font-medium tracking-tight text-[var(--al-ink)]">
                      {layer.title}
                    </h3>
                  </div>

                  {/* High-contrast compact monospace inline stack labels separated by / */}
                  <p className="mt-2.5 flex flex-wrap items-center gap-y-1 font-mono text-xs leading-relaxed text-[var(--al-ink-muted)]">
                    {stackTokens.map((token, tokenIdx) => (
                      <span key={token} className="inline-flex items-center">
                        <span>{token}</span>
                        {tokenIdx < stackTokens.length - 1 ? (
                          <span
                            aria-hidden="true"
                            className="mx-2 text-[var(--al-ink-subtle)]"
                          >
                            /
                          </span>
                        ) : null}
                      </span>
                    ))}
                  </p>

                  <ul className="mt-5 space-y-3">
                    {layer.points.map((point) => (
                      <li
                        key={point}
                        className="flex items-start gap-3 text-sm leading-[1.72] text-[var(--al-ink)]"
                      >
                        <span
                          aria-hidden="true"
                          className="mt-[10px] h-1 w-1 shrink-0 rounded-[1px] bg-[var(--al-accent)]"
                        />
                        <span>{point}</span>
                      </li>
                    ))}
                  </ul>
                </article>
              );
            })}
          </div>
        </div>
      </div>
    </section>
  );
}

export default ArchitecturePlane;
