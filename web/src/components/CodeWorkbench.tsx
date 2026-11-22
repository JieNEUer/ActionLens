import { useEffect, useMemo, useRef, useState } from 'react';
import { Check, Copy, FileCode2 } from 'lucide-react';
import type { SiteContent } from '../data/content';
import {
  computeStepTargetScrollTop,
  computeStickyStepIndex,
  inferLanguageFromFilename,
  resolveStepWithHysteresis,
} from '../lib/scroll-steps';
import { computeScrollTensionPull } from '../lib/sticky-indicator';
import { useSmoothHeight } from '../lib/useSmoothHeight';
import { useViscousIndicator } from '../lib/useViscousIndicator';
import { TypewriterCode } from './motion/TypewriterCode';

export interface CodeWorkbenchProps {
  content: SiteContent['workbench'];
  theme: 'dark' | 'light';
}

export function CodeWorkbench({ content }: CodeWorkbenchProps) {
  const [activeId, setActiveId] = useState(content.tabs[0].id);
  const [stepDir, setStepDir] = useState<1 | -1>(1);
  const [animateTyping, setAnimateTyping] = useState(false);
  const [copiedId, setCopiedId] = useState<string | null>(null);

  const sectionRef = useRef<HTMLElement>(null);
  const tablistRef = useRef<HTMLDivElement>(null);
  const rowHighlightRef = useRef<HTMLDivElement>(null);
  const activeIndexRef = useRef(0);
  const manualLockUntilRef = useRef(0);

  const tabIds = useMemo(
    () => content.tabs.map((tab) => tab.id),
    [content.tabs],
  );

  const activeIndex = Math.max(0, tabIds.indexOf(activeId));
  const activeTab = content.tabs[activeIndex] ?? content.tabs[0];

  const { outerRef: codeHeightRef, innerRef: codeMeasureRef } =
    useSmoothHeight<HTMLDivElement, HTMLDivElement>();

  const indicatorRefs = useMemo(() => [rowHighlightRef], []);

  const { setScrollPull } = useViscousIndicator({
    axis: 'y',
    activeIndex,
    containerRef: tablistRef,
    indicatorRefs,
  });

  const setScrollPullRef = useRef(setScrollPull);
  setScrollPullRef.current = setScrollPull;

  // Sticky scroll-driven stepping on desktop with hysteresis and viscous row glide
  useEffect(() => {
    const section = sectionRef.current;
    if (!section) return;

    const scroller = section.closest(
      '[data-particle-scroll-content]',
    ) as HTMLElement | null;
    const scrollTarget: EventTarget = scroller ?? window;
    const desktopQuery = window.matchMedia('(min-width: 1024px)');
    let raf = 0;

    const updateFromScroll = () => {
      raf = 0;
      if (!desktopQuery.matches) {
        setScrollPullRef.current(0);
        return;
      }

      const rect = section.getBoundingClientRect();
      const vh = Math.max(window.innerHeight, 1);
      const { progress, inPinnedZone } = computeStickyStepIndex(
        rect.top,
        rect.height,
        vh,
        tabIds.length,
        56,
      );

      if (!inPinnedZone) {
        setScrollPullRef.current(0);
        return;
      }

      if (performance.now() < manualLockUntilRef.current) {
        setScrollPullRef.current(0);
        return;
      }

      const nextStep = resolveStepWithHysteresis(
        activeIndexRef.current,
        progress,
        tabIds.length,
        0.045,
      );

      if (nextStep !== activeIndexRef.current) {
        const dir: 1 | -1 = nextStep > activeIndexRef.current ? 1 : -1;
        activeIndexRef.current = nextStep;
        const nextId = tabIds[nextStep];
        if (nextId) {
          setScrollPullRef.current(0);
          setStepDir(dir);
          setAnimateTyping(false);
          setActiveId(nextId);
        }
      } else {
        const pull = computeScrollTensionPull(
          progress,
          activeIndexRef.current,
          tabIds.length,
          7.5,
        );
        setScrollPullRef.current(pull);
      }
    };

    const schedule = () => {
      if (!raf) raf = requestAnimationFrame(updateFromScroll);
    };

    const cancelManualLock = () => {
      manualLockUntilRef.current = 0;
    };

    scrollTarget.addEventListener('scroll', schedule, { passive: true });
    scrollTarget.addEventListener('wheel', cancelManualLock, { passive: true });
    scrollTarget.addEventListener('touchstart', cancelManualLock, { passive: true });
    window.addEventListener('resize', schedule, { passive: true });
    desktopQuery.addEventListener('change', schedule);
    updateFromScroll();

    return () => {
      if (raf) cancelAnimationFrame(raf);
      scrollTarget.removeEventListener('scroll', schedule);
      scrollTarget.removeEventListener('wheel', cancelManualLock);
      scrollTarget.removeEventListener('touchstart', cancelManualLock);
      window.removeEventListener('resize', schedule);
      desktopQuery.removeEventListener('change', schedule);
    };
  }, [tabIds]);

  const handleSelectTab = (nextId: (typeof content.tabs)[number]['id']) => {
    const stepIndex = tabIds.indexOf(nextId);
    if (stepIndex >= 0) {
      const dir: 1 | -1 = stepIndex >= activeIndexRef.current ? 1 : -1;
      setStepDir(dir);
      setScrollPullRef.current(0);
      activeIndexRef.current = stepIndex;

      const section = sectionRef.current;
      const scroller = section?.closest(
        '[data-particle-scroll-content]',
      ) as HTMLElement | null;
      if (section && window.matchMedia('(min-width: 1024px)').matches) {
        const rect = section.getBoundingClientRect();
        const vh = Math.max(window.innerHeight, 1);
        const currentTop = scroller ? scroller.scrollTop : window.scrollY;
        const { inPinnedZone } = computeStickyStepIndex(
          rect.top,
          rect.height,
          vh,
          tabIds.length,
          56,
        );
        if (inPinnedZone) {
          manualLockUntilRef.current = performance.now() + 520;
          const targetTop = computeStepTargetScrollTop(
            currentTop,
            rect.top,
            rect.height,
            vh,
            stepIndex,
            tabIds.length,
            56,
          );
          const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
          if (scroller) {
            scroller.scrollTo({ top: targetTop, behavior: reduced ? 'auto' : 'smooth' });
          } else {
            window.scrollTo({ top: targetTop, behavior: reduced ? 'auto' : 'smooth' });
          }
        }
      }
    }
    setAnimateTyping(true);
    setActiveId(nextId);
  };

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(activeTab.code);
    } catch {
      // Visual fallback in sandboxed frames
    }
    setCopiedId(activeTab.id);
    window.setTimeout(() => setCopiedId(null), 1800);
  };

  const isCopied = copiedId === activeTab.id;

  return (
    <section
      id="workbench"
      ref={sectionRef}
      data-sticky-runway="true"
      className="relative scroll-mt-14 border-t border-[var(--al-hairline)] py-20 lg:min-h-[240vh] lg:py-0"
    >
      {/* Top-anchored sticky frame guarantees heading and IDE viewport stay locked across variable-length snippets */}
      <div className="lg:sticky lg:top-14 lg:flex lg:min-h-[calc(100dvh-3.5rem)] lg:items-start lg:pt-[clamp(3rem,8vh,5.5rem)] lg:pb-12">
        <div className="mx-auto w-full max-w-6xl px-5 sm:px-8">
          <div className="max-w-2xl">
            <h2 className="al-headline text-3xl font-medium leading-tight text-[var(--al-ink)] sm:text-[2.35rem]">
              {content.title}
            </h2>
          </div>

          {/* Unified IDE Viewport: single 1px border (6px radius, zero shadow), 1px internal vertical divider */}
          <div className="al-instrument-panel mt-10 overflow-hidden rounded-[6px] lg:mt-11">
            {/* Top IDE header bar */}
            <div className="flex items-center justify-between gap-4 border-b border-[var(--al-hairline)] bg-[var(--al-surface-header)] px-4 py-2.5 sm:px-5">
              <div
                key={activeTab.filename}
                className={`${stepDir >= 0 ? 'al-stage-enter' : 'al-stage-enter-reverse'} inline-flex items-center gap-2 font-mono text-xs`}
              >
                <FileCode2
                  className="h-3.5 w-3.5 text-[var(--al-accent)]"
                  strokeWidth={1.6}
                  aria-hidden="true"
                />
                <span className="font-medium text-[var(--al-ink)]">
                  {activeTab.filename}
                </span>
              </div>

              <button
                type="button"
                onClick={handleCopy}
                aria-label={isCopied ? content.copied : content.copy}
                title={isCopied ? content.copied : content.copy}
                className={`al-press inline-flex h-7 items-center justify-center gap-1.5 rounded-[4px] px-2.5 font-mono text-[11px] font-medium ${
                  isCopied ? 'al-btn-emerald' : 'al-btn-secondary'
                }`}
              >
                {isCopied ? (
                  <>
                    <Check
                      className="h-3.5 w-3.5"
                      strokeWidth={1.8}
                      aria-hidden="true"
                    />
                    <span>{content.copied}</span>
                  </>
                ) : (
                  <>
                    <Copy
                      className="h-3.5 w-3.5 text-[var(--al-control-muted)]"
                      strokeWidth={1.6}
                      aria-hidden="true"
                    />
                    <span>{content.copy}</span>
                  </>
                )}
              </button>
            </div>

            {/* Split IDE body: elevated flat VS Code/Zed file tree + smooth-height code editor */}
            <div className="grid grid-cols-1 lg:grid-cols-12 lg:divide-x lg:divide-[var(--al-hairline)]">
              <div className="border-b border-[var(--al-hairline)] bg-[var(--al-surface-rail)] lg:col-span-4 lg:border-b-0">
                <div
                  ref={tablistRef}
                  role="tablist"
                  aria-label="Code examples"
                  className="al-scroll relative flex flex-row overflow-x-auto lg:flex-col lg:overflow-x-visible"
                >
                  {/* Viscous dual-spring full-bleed active row highlight with crisp 2px optical-cobalt left tick */}
                  <div
                    ref={rowHighlightRef}
                    data-testid="workbench-viscous-pill"
                    aria-hidden="true"
                    className="pointer-events-none absolute inset-x-0 top-0 hidden border-l-2 border-[var(--al-accent)] bg-[var(--al-accent-active-bg)] opacity-0 shadow-[inset_0_1px_0_var(--al-accent-active-edge),inset_0_-1px_0_var(--al-accent-active-edge)] will-change-transform lg:block"
                    style={{ height: 48 }}
                  />

                  {content.tabs.map((tab) => {
                    const selected = tab.id === activeTab.id;
                    return (
                      <button
                        key={tab.id}
                        type="button"
                        role="tab"
                        aria-selected={selected}
                        onClick={() => handleSelectTab(tab.id)}
                        className={`relative z-10 flex shrink-0 items-center justify-between gap-3 whitespace-nowrap border-b-2 px-4 py-3 text-left transition-colors duration-150 lg:w-full lg:border-b lg:border-[var(--al-hairline)] lg:last:border-b-0 ${
                          selected
                            ? 'border-[var(--al-accent)] bg-[var(--al-accent-active-bg)] text-[var(--al-ink)] lg:border-[var(--al-hairline)] lg:bg-transparent'
                            : 'border-transparent text-[var(--al-control-muted)] hover:bg-[var(--al-btn-bg-hover)]/75 hover:text-[var(--al-ink)]'
                        }`}
                      >
                        <span className={`text-sm ${selected ? 'font-medium text-[var(--al-ink)]' : 'font-normal'}`}>
                          {tab.label}
                        </span>
                        <span
                          className={`hidden font-mono text-[11px] transition-colors duration-150 sm:inline ${
                            selected
                              ? 'font-medium text-[var(--al-accent)]'
                              : 'text-[var(--al-control-subtle)]'
                          }`}
                        >
                          {tab.filename}
                        </span>
                      </button>
                    );
                  })}
                </div>
              </div>

              <div className="bg-[var(--al-surface)] p-5 sm:p-6 lg:col-span-8">
                {/* Smooth-height morphing viewport eliminates abrupt vertical jump between snippets */}
                <div ref={codeHeightRef} className="overflow-hidden">
                  <div ref={codeMeasureRef} className="min-h-[260px]">
                    <div
                      key={animateTyping ? 'typing' : activeTab.id}
                      className={`${animateTyping ? '' : stepDir >= 0 ? 'al-stage-enter' : 'al-stage-enter-reverse'} al-scroll overflow-x-auto overscroll-x-contain`}
                    >
                      <TypewriterCode
                        code={activeTab.code}
                        language={inferLanguageFromFilename(activeTab.filename)}
                        streamKey={activeTab.id}
                        durationMs={340}
                        instant={!animateTyping}
                        className="text-[13px] leading-[1.8]"
                      />
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}

export default CodeWorkbench;
