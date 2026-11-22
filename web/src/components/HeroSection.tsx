import { useEffect, useRef, useState, type MouseEvent } from 'react';
import { ArrowDown, Check, Copy, Terminal } from 'lucide-react';
import type { SiteContent } from '../data/content';
import { scrollToSectionId } from '../lib/useScrollReveal';
import { ActionLensGrid } from './motion/ActionLensGrid';

export interface HeroSectionProps {
  content: SiteContent['hero'];
  theme: 'dark' | 'light';
  pulseTrigger: number;
  pulseTone: 'accent' | 'emerald' | 'amber' | 'rose';
}

export function HeroSection({
  content,
  theme,
  pulseTrigger,
  pulseTone,
}: HeroSectionProps) {
  const [copied, setCopied] = useState(false);
  const heroRef = useRef<HTMLElement>(null);
  const stageRef = useRef<HTMLDivElement>(null);
  const headlineRef = useRef<HTMLDivElement>(null);
  const telemetryRef = useRef<HTMLDivElement>(null);

  // Zero-dependency 60fps scroll parallax directly updating transform + opacity
  useEffect(() => {
    const hero = heroRef.current;
    const stage = stageRef.current;
    const headline = headlineRef.current;
    const telemetry = telemetryRef.current;
    if (!hero || !stage || !headline || !telemetry) return;

    const scroller = hero.closest('[data-particle-scroll-content]') as HTMLElement | null;
    const scrollTarget: EventTarget = scroller ?? window;
    const mq = window.matchMedia('(prefers-reduced-motion: reduce)');
    let raf = 0;

    const update = () => {
      raf = 0;
      if (mq.matches) {
        stage.style.opacity = '1';
        headline.style.transform = 'translate3d(0, 0, 0)';
        telemetry.style.transform = 'translate3d(0, 0, 0)';
        return;
      }
      const rect = hero.getBoundingClientRect();
      const h = Math.max(rect.height, 1);
      const p = Math.min(1, Math.max(0, -rect.top / h));
      headline.style.transform = `translate3d(0, ${(-p * 44).toFixed(2)}px, 0)`;
      telemetry.style.transform = `translate3d(0, ${(p * 32).toFixed(2)}px, 0)`;
      stage.style.opacity = Math.max(0.24, 1 - p * 0.84).toFixed(3);
    };

    const schedule = () => {
      if (!raf) raf = requestAnimationFrame(update);
    };

    scrollTarget.addEventListener('scroll', schedule, { passive: true });
    window.addEventListener('resize', schedule, { passive: true });
    mq.addEventListener('change', schedule);
    update();

    return () => {
      if (raf) cancelAnimationFrame(raf);
      scrollTarget.removeEventListener('scroll', schedule);
      window.removeEventListener('resize', schedule);
      mq.removeEventListener('change', schedule);
    };
  }, []);

  const handleCopyInstall = async () => {
    try {
      await navigator.clipboard.writeText('pip install actionlens');
    } catch {
      // Visual confirmation fallback in sandboxed frames
    }
    setCopied(true);
    window.setTimeout(() => setCopied(false), 1800);
  };

  return (
    <section
      id="top"
      ref={heroRef}
      className="relative isolate flex min-h-[calc(100svh-3.5rem)] items-center overflow-hidden pb-16 pt-12 sm:pb-24 sm:pt-16"
    >
      {/* Full-bleed interactive ASCII-pixel optical boundary field */}
      <div
        className="pointer-events-none absolute inset-0 -z-10"
        data-particle-ignore="true"
      >
        <ActionLensGrid
          theme={theme}
          pulseTrigger={pulseTrigger}
          pulseTone={pulseTone}
        />
        <div
          aria-hidden="true"
          className="absolute inset-x-0 bottom-0 h-32"
          style={{
            background:
              'linear-gradient(to bottom, transparent 0%, var(--al-bg) 100%)',
          }}
        />
      </div>

      <div
        ref={stageRef}
        className="mx-auto w-full max-w-6xl px-5 sm:px-8"
      >
        <div className="grid grid-cols-1 items-end gap-14 lg:grid-cols-12 lg:gap-12">
          {/* Left: unified high-contrast editorial headline & precision actions */}
          <div ref={headlineRef} className="will-change-transform lg:col-span-8">
            <p className="mb-5 inline-flex items-center gap-2.5 font-mono text-[11px] tracking-wide text-[var(--al-ink-muted)] tabular-nums">
              <span
                aria-hidden="true"
                className="inline-block h-[1px] w-4 bg-[var(--al-accent)]"
              />
              <span>{content.meta}</span>
            </p>

            <h1 className="al-headline text-[2.1rem] font-medium leading-[1.15] text-[var(--al-ink)] sm:text-[3.3rem] lg:text-[3.85rem]">
              <span className="block">{content.headlineLine1}</span>
              <span className="mt-2 block">
                {(() => {
                  const line = content.headlineLine2;
                  const target = line.includes('治理透镜')
                    ? '治理透镜'
                    : line.includes('tool boundary')
                      ? 'tool boundary'
                      : '';
                  if (!target) return line;
                  const idx = line.indexOf(target);
                  return (
                    <>
                      {line.slice(0, idx)}
                      <span className="border-b-[1.5px] border-[var(--al-accent)] pb-[2px]">
                        {target}
                      </span>
                      {line.slice(idx + target.length)}
                    </>
                  );
                })()}
              </span>
            </h1>

            <p className="mt-7 max-w-xl text-pretty text-base leading-[1.72] text-[var(--al-ink-muted)] sm:text-[17px]">
              {content.subheadline}
            </p>

            {/* Disciplined CTA hierarchy: 1 solid 4px primary CTA + text secondary + 1px terminal command strip */}
            <div className="mt-10 flex flex-wrap items-center gap-3.5">
              <a
                href="#simulator"
                onClick={(e: MouseEvent<HTMLAnchorElement>) => {
                  e.preventDefault();
                  scrollToSectionId('simulator');
                }}
                className="al-press inline-flex h-[42px] items-center gap-2 rounded-[4px] bg-[var(--al-ink)] px-5 text-sm font-medium text-[var(--al-bg)] hover:opacity-90"
              >
                <span>{content.ctaPrimary}</span>
                <ArrowDown className="h-4 w-4" strokeWidth={1.6} aria-hidden="true" />
              </a>

              <a
                href="#workbench"
                onClick={(e: MouseEvent<HTMLAnchorElement>) => {
                  e.preventDefault();
                  scrollToSectionId('workbench');
                }}
                className="al-btn-secondary al-press inline-flex h-[42px] items-center gap-1.5 rounded-[4px] px-4 text-sm font-medium"
              >
                <span>{content.ctaSecondary}</span>
              </a>

              <div className="inline-flex h-[42px] items-center overflow-hidden rounded-[4px] border border-[var(--al-btn-border)] bg-[var(--al-btn-bg)] shadow-[inset_0_1px_0_var(--al-btn-specular)] sm:ml-1.5">
                <div className="flex items-center gap-2.5 px-3.5">
                  <Terminal
                    className="h-3.5 w-3.5 shrink-0 text-[var(--al-control-subtle)]"
                    strokeWidth={1.6}
                    aria-hidden="true"
                  />
                  <code className="font-mono text-[13px] text-[var(--al-ink)]">
                    pip install actionlens
                  </code>
                </div>
                <button
                  type="button"
                  onClick={handleCopyInstall}
                  aria-label={copied ? content.copied : `${content.copy} pip install actionlens`}
                  title={copied ? content.copied : content.copy}
                  className="al-press inline-flex h-full items-center justify-center gap-1.5 border-l border-[var(--al-btn-border)] bg-[var(--al-surface-header)] px-3 font-mono text-xs text-[var(--al-control-muted)] hover:bg-[var(--al-btn-bg-hover)] hover:text-[var(--al-ink)]"
                >
                  {copied ? (
                    <>
                      <Check
                        className="h-3.5 w-3.5 text-[var(--al-emerald)]"
                        strokeWidth={1.8}
                        aria-hidden="true"
                      />
                      <span className="text-[11px] text-[var(--al-emerald)]">
                        {content.copied}
                      </span>
                    </>
                  ) : (
                    <Copy className="h-3.5 w-3.5" strokeWidth={1.6} aria-hidden="true" />
                  )}
                </button>
              </div>
            </div>
          </div>

          {/* Right: calibrated technical specification table anchored with 4 corner (+) reticles */}
          <div
            ref={telemetryRef}
            className="will-change-transform lg:col-span-4 lg:pb-1"
          >
            <div className="al-instrument-panel-translucent relative rounded-[4px]">
              {/* 4 corner (+) optical calibration reticles */}
              <span aria-hidden="true" className="al-reticle -left-[4.5px] -top-[4.5px]" />
              <span aria-hidden="true" className="al-reticle -right-[4.5px] -top-[4.5px]" />
              <span aria-hidden="true" className="al-reticle -bottom-[4.5px] -left-[4.5px]" />
              <span aria-hidden="true" className="al-reticle -bottom-[4.5px] -right-[4.5px]" />

              <div className="flex items-center justify-between border-b border-[var(--al-hairline)] px-5 py-3 font-mono text-[11px]">
                <span className="font-medium text-[var(--al-ink)]">@lens.tool</span>
                <span className="inline-flex items-center gap-1.5 text-[var(--al-accent)]">
                  <span
                    aria-hidden="true"
                    className="h-1.5 w-1.5 rounded-[2px] bg-[var(--al-accent)]"
                  />
                  <span>boundary active</span>
                </span>
              </div>

              <dl className="divide-y divide-[var(--al-hairline-subtle)] px-5">
                {content.telemetry.map((row) => (
                  <div
                    key={row.label}
                    className="flex items-baseline justify-between gap-4 py-3.5"
                  >
                    <dt className="text-xs text-[var(--al-ink-muted)]">
                      {row.label}
                    </dt>
                    <dd className="font-mono text-xs font-medium text-[var(--al-ink)] tabular-nums">
                      {row.value}
                    </dd>
                  </div>
                ))}
              </dl>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}

export default HeroSection;
