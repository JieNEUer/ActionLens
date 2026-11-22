import { useEffect, useMemo, useRef, useState } from 'react';
import {
  Play,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  ShieldCheck,
} from 'lucide-react';
import type { Lang, SiteContent } from '../data/content';
import {
  computeStepTargetScrollTop,
  computeStickyStepIndex,
  resolveStepWithHysteresis,
} from '../lib/scroll-steps';
import { computeScrollTensionPull } from '../lib/sticky-indicator';
import { useSmoothHeight } from '../lib/useSmoothHeight';
import { useViscousIndicator } from '../lib/useViscousIndicator';
import {
  appendEvidenceEntry,
  reconcileUncertainOutcome,
  resolveApprovalTicket,
  runScenarioSimulation,
  type EvidenceEntry,
  type GovernanceStatus,
  type ScenarioId,
  type SimulationOutcome,
} from '../lib/simulator';
import { TypewriterCode } from './motion/TypewriterCode';

export interface BoundarySimulatorProps {
  content: SiteContent['simulator'];
  lang: Lang;
  theme: 'dark' | 'light';
  onPulse?: (tone: 'accent' | 'emerald' | 'amber' | 'rose') => void;
}

function toneForStatus(status: GovernanceStatus): {
  color: string;
  bg: string;
  ring: string;
  pulse: 'accent' | 'emerald' | 'amber' | 'rose';
} {
  switch (status) {
    case 'SUCCEEDED':
    case 'CACHE_HIT':
    case 'IDEMPOTENT_REPLAY':
    case 'RECONCILED':
      return {
        color: 'var(--al-emerald)',
        bg: 'var(--al-emerald-soft)',
        ring: 'var(--al-emerald-ring)',
        pulse: 'emerald',
      };
    case 'APPROVAL_PENDING':
    case 'UNCERTAIN':
      return {
        color: 'var(--al-amber)',
        bg: 'var(--al-amber-soft)',
        ring: 'var(--al-amber-ring)',
        pulse: 'amber',
      };
    case 'DENIED':
      return {
        color: 'var(--al-accent)',
        bg: 'var(--al-accent-soft)',
        ring: 'var(--al-accent-ring)',
        pulse: 'accent',
      };
    default:
      return {
        color: 'var(--al-rose)',
        bg: 'var(--al-rose-soft)',
        ring: 'var(--al-rose-ring)',
        pulse: 'rose',
      };
  }
}

function formatBytes(bytes: number): string {
  return bytes >= 1024 ? `${(bytes / 1024).toFixed(1)} KB` : `${bytes} B`;
}

export function BoundarySimulator({
  content,
  lang,
  onPulse,
}: BoundarySimulatorProps) {
  const [scenario, setScenario] = useState<ScenarioId>('budget');
  const [stepDir, setStepDir] = useState<1 | -1>(1);
  const [animateTyping, setAnimateTyping] = useState(false);
  const [governed, setGoverned] = useState(true);
  const [attempt, setAttempt] = useState(1);
  const [streamVersion, setStreamVersion] = useState(0);
  const [outcome, setOutcome] = useState<SimulationOutcome>(() =>
    runScenarioSimulation('budget', true, 1),
  );
  const [chain, setChain] = useState<EvidenceEntry[]>(() => {
    const initial = runScenarioSimulation('budget', true, 1);
    return appendEvidenceEntry([], initial, '08:42:01');
  });

  const sectionRef = useRef<HTMLElement>(null);
  const tablistRef = useRef<HTMLDivElement>(null);
  const underlineRef = useRef<HTMLDivElement>(null);
  const governedRef = useRef(governed);
  const activeStepRef = useRef(0);
  const manualLockUntilRef = useRef(0);
  const onPulseRef = useRef(onPulse);

  useEffect(() => {
    governedRef.current = governed;
  }, [governed]);

  useEffect(() => {
    onPulseRef.current = onPulse;
  }, [onPulse]);

  const scenarioIds = useMemo(
    () => content.scenarios.map((item) => item.id),
    [content.scenarios],
  );

  const activeIndex = Math.max(0, scenarioIds.indexOf(scenario));
  const activeScenario = content.scenarios[activeIndex] ?? content.scenarios[0];

  const { outerRef: jsonHeightRef, innerRef: jsonMeasureRef } =
    useSmoothHeight<HTMLDivElement, HTMLDivElement>();

  const indicatorRefs = useMemo(() => [underlineRef], []);
  const { setScrollPull } = useViscousIndicator({
    axis: 'x',
    activeIndex,
    containerRef: tablistRef,
    indicatorRefs,
  });

  const setScrollPullRef = useRef(setScrollPull);
  setScrollPullRef.current = setScrollPull;

  const stampTime = () => new Date().toTimeString().slice(0, 8);

  const commitOutcome = (next: SimulationOutcome) => {
    setAnimateTyping(true);
    setOutcome(next);
    setStreamVersion((v) => v + 1);
    setChain((prev) => appendEvidenceEntry(prev, next, stampTime()));
    onPulseRef.current?.(toneForStatus(next.status).pulse);
  };

  // Sticky scroll-driven stepping on desktop with hysteresis and viscous tension pull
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
        scenarioIds.length,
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
        activeStepRef.current,
        progress,
        scenarioIds.length,
        0.045,
      );

      if (nextStep !== activeStepRef.current) {
        const dir: 1 | -1 = nextStep > activeStepRef.current ? 1 : -1;
        activeStepRef.current = nextStep;
        const nextScenario = scenarioIds[nextStep];
        if (nextScenario) {
          setScrollPullRef.current(0);
          setStepDir(dir);
          setAnimateTyping(false);
          setScenario(nextScenario);
          setAttempt(1);
          const nextOutcome = runScenarioSimulation(
            nextScenario,
            governedRef.current,
            1,
          );
          setOutcome(nextOutcome);
          setStreamVersion((v) => v + 1);
          setChain((prev) => appendEvidenceEntry(prev, nextOutcome, stampTime()));
          onPulseRef.current?.(toneForStatus(nextOutcome.status).pulse);
        }
      } else {
        const pull = computeScrollTensionPull(
          progress,
          activeStepRef.current,
          scenarioIds.length,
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
  }, [scenarioIds]);

  const handleSelectScenario = (nextScenario: ScenarioId) => {
    const stepIndex = scenarioIds.indexOf(nextScenario);
    if (stepIndex >= 0) {
      const dir: 1 | -1 = stepIndex >= activeStepRef.current ? 1 : -1;
      setStepDir(dir);
      setScrollPullRef.current(0);
      activeStepRef.current = stepIndex;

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
          scenarioIds.length,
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
            scenarioIds.length,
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

    setScenario(nextScenario);
    setAttempt(1);
    commitOutcome(runScenarioSimulation(nextScenario, governed, 1));
  };

  const handleToggleGoverned = (nextGoverned: boolean) => {
    setGoverned(nextGoverned);
    setAttempt(1);
    commitOutcome(runScenarioSimulation(scenario, nextGoverned, 1));
  };

  const handleRun = () => {
    const nextAttempt = scenario === 'idempotency' ? attempt + 1 : 1;
    setAttempt(nextAttempt);
    commitOutcome(runScenarioSimulation(scenario, governed, nextAttempt));
  };

  const handleApprovalDecision = (decision: 'APPROVED' | 'DENIED') => {
    commitOutcome(resolveApprovalTicket(outcome, decision));
  };

  const handleReconcile = () => {
    commitOutcome(reconcileUncertainOutcome(outcome));
  };

  const statusTone = toneForStatus(outcome.status);
  const summaryText = lang === 'zh' ? outcome.summary_zh : outcome.summary_en;
  const formattedJson = useMemo(
    () => JSON.stringify(outcome.structured_output, null, 2),
    [outcome.structured_output],
  );
  const visibleChain = chain.slice(-4);

  return (
    <section
      id="simulator"
      ref={sectionRef}
      data-sticky-runway="true"
      className="relative scroll-mt-14 border-t border-[var(--al-hairline)] py-20 lg:min-h-[210vh] lg:py-0"
    >
      {/* Top-anchored sticky frame keeps heading, tabs, and controls stationary when JSON/chain height varies */}
      <div className="lg:sticky lg:top-14 lg:flex lg:min-h-[calc(100dvh-3.5rem)] lg:items-start lg:pt-[clamp(2.25rem,5.5vh,4.25rem)] lg:pb-10">
        <div className="mx-auto w-full max-w-6xl px-5 sm:px-8">
          {/* Header row: editorial display heading + 4px precision segmented governance switch */}
          <div className="flex flex-col gap-5 md:flex-row md:items-end md:justify-between">
            <h2 className="al-headline text-3xl font-medium leading-tight text-[var(--al-ink)] sm:text-[2.35rem]">
              {content.title}
            </h2>

            <div
              role="group"
              aria-label="Governance mode"
              className="inline-flex self-start rounded-[4px] border border-[var(--al-btn-border)] bg-[var(--al-surface-header)] p-[3px] shadow-[inset_0_1px_0_var(--al-btn-specular)]"
            >
              <button
                type="button"
                aria-pressed={!governed}
                onClick={() => handleToggleGoverned(false)}
                className={`al-press inline-flex items-center gap-1.5 whitespace-nowrap rounded-[2px] px-3.5 py-1.5 text-xs font-medium ${
                  !governed
                    ? 'al-btn-rose'
                    : 'border border-transparent text-[var(--al-control-muted)] hover:text-[var(--al-ink)]'
                }`}
              >
                <ShieldAlert className="h-3.5 w-3.5" strokeWidth={1.6} aria-hidden="true" />
                <span>{content.modeUngoverned}</span>
              </button>
              <button
                type="button"
                aria-pressed={governed}
                onClick={() => handleToggleGoverned(true)}
                className={`al-press inline-flex items-center gap-1.5 whitespace-nowrap rounded-[2px] px-3.5 py-1.5 text-xs font-medium ${
                  governed
                    ? 'border border-transparent bg-[var(--al-ink)] text-[var(--al-bg)]'
                    : 'border border-transparent text-[var(--al-control-muted)] hover:text-[var(--al-ink)]'
                }`}
              >
                <ShieldCheck className="h-3.5 w-3.5" strokeWidth={1.6} aria-hidden="true" />
                <span>{content.modeGoverned}</span>
              </button>
            </div>
          </div>

          {/* 12-column precision split workspace */}
          <div className="mt-10 grid grid-cols-1 items-start gap-10 lg:mt-11 lg:grid-cols-12 lg:gap-12">
            {/* Left control & verdict column */}
            <div className="lg:col-span-5">
              {/* Hairline baseline + crisp 2px viscous dual-spring underline (zero decorative 01/04 counter) */}
              <div className="relative border-b border-[var(--al-hairline)]">
                <div
                  ref={tablistRef}
                  role="tablist"
                  aria-label="Simulation scenarios"
                  className="relative flex flex-wrap gap-x-6 gap-y-2.5"
                >
                  {content.scenarios.map((item) => {
                    const selected = item.id === scenario;
                    return (
                      <button
                        key={item.id}
                        type="button"
                        role="tab"
                        aria-selected={selected}
                        onClick={() => handleSelectScenario(item.id)}
                        className={`relative whitespace-nowrap rounded-[2px] pb-2.5 text-sm font-medium transition-colors duration-150 ${
                          selected
                            ? 'text-[var(--al-ink)]'
                            : 'text-[var(--al-control-muted)] hover:text-[var(--al-ink)]'
                        }`}
                      >
                        <span>{item.shortLabel}</span>
                        {/* Static fallback only for very narrow multi-row screens */}
                        <span
                          aria-hidden="true"
                          className={`absolute inset-x-0 -bottom-px h-[2px] bg-[var(--al-accent)] transition-opacity duration-150 sm:hidden ${
                            selected ? 'opacity-100' : 'opacity-0'
                          }`}
                        />
                      </button>
                    );
                  })}

                  {/* Viscous dual-spring sliding underline riding cleanly on the 1px baseline */}
                  <div
                    ref={underlineRef}
                    data-testid="simulator-viscous-underline"
                    aria-hidden="true"
                    className="pointer-events-none absolute -bottom-px left-0 hidden h-[2px] bg-[var(--al-accent)] opacity-0 will-change-transform sm:block"
                    style={{ width: 56 }}
                  />
                </div>
              </div>

              <div
                key={`${scenario}-${governed}-${outcome.status}`}
                className={`${stepDir >= 0 ? 'al-stage-enter' : 'al-stage-enter-reverse'} mt-7`}
              >
                <p className="font-mono text-xs text-[var(--al-ink-muted)]">
                  <span className="text-[var(--al-accent)]">
                    {activeScenario.toolSig}
                  </span>
                  <span className="mx-2 text-[var(--al-ink-subtle)]">/</span>
                  <span>{activeScenario.riskLabel}</span>
                </p>

                <h3 className="al-display mt-2.5 text-[21px] font-medium tracking-tight text-[var(--al-ink)]">
                  {activeScenario.title}
                </h3>

                {/* Flat 1px-bordered status readout with 6px semantic dot (no candy tint block, no drop shadow) */}
                <div
                  className="al-instrument-panel mt-5 rounded-[4px] p-4"
                  style={{ borderColor: statusTone.ring }}
                >
                  <div className="flex items-center justify-between gap-3 font-mono text-xs">
                    <span
                      className="inline-flex items-center gap-2 font-medium"
                      style={{ color: statusTone.color }}
                    >
                      <span
                        aria-hidden="true"
                        className="h-1.5 w-1.5 shrink-0 rounded-[2px]"
                        style={{ backgroundColor: statusTone.color }}
                      />
                      <span>{outcome.status}</span>
                    </span>
                    <span className="text-[var(--al-ink-muted)]">
                      {outcome.tool_name}()
                    </span>
                  </div>
                  <p className="mt-2.5 text-sm leading-relaxed text-[var(--al-ink)]">
                    {summaryText}
                  </p>
                </div>

                {/* Disciplined action row: 1 solid primary CTA + 1px semantic bordered secondary actions with 6px status dots */}
                <div className="mt-5 flex flex-wrap gap-2.5">
                  <button
                    type="button"
                    onClick={handleRun}
                    className="al-press inline-flex h-9 items-center gap-2 whitespace-nowrap rounded-[4px] bg-[var(--al-ink)] px-4 text-xs font-medium text-[var(--al-bg)] hover:opacity-90"
                  >
                    {scenario === 'idempotency' ? (
                      <RefreshCw className="h-3.5 w-3.5" strokeWidth={1.6} aria-hidden="true" />
                    ) : (
                      <Play className="h-3.5 w-3.5" strokeWidth={1.6} aria-hidden="true" />
                    )}
                    <span>
                      {scenario === 'idempotency'
                        ? content.retryButton
                        : content.runButton}
                    </span>
                  </button>

                  {scenario === 'approval' &&
                    governed &&
                    outcome.status === 'APPROVAL_PENDING' && (
                      <>
                        <button
                          type="button"
                          onClick={() => handleApprovalDecision('APPROVED')}
                          className="al-btn-emerald al-press inline-flex h-9 items-center gap-2 whitespace-nowrap rounded-[4px] px-3.5 text-xs font-medium"
                        >
                          <span
                            aria-hidden="true"
                            className="h-1.5 w-1.5 shrink-0 rounded-[2px] bg-[var(--al-emerald)]"
                          />
                          <span>{content.approveButton}</span>
                        </button>
                        <button
                          type="button"
                          onClick={() => handleApprovalDecision('DENIED')}
                          className="al-btn-rose al-press inline-flex h-9 items-center gap-2 whitespace-nowrap rounded-[4px] px-3.5 text-xs font-medium"
                        >
                          <span
                            aria-hidden="true"
                            className="h-1.5 w-1.5 shrink-0 rounded-[2px] bg-[var(--al-rose)]"
                          />
                          <span>{content.denyButton}</span>
                        </button>
                      </>
                    )}

                  {scenario === 'uncertain' &&
                    governed &&
                    outcome.status === 'UNCERTAIN' && (
                      <button
                        type="button"
                        onClick={handleReconcile}
                        className="al-btn-emerald al-press inline-flex h-9 items-center gap-2 whitespace-nowrap rounded-[4px] px-3.5 text-xs font-medium"
                      >
                        <span
                          aria-hidden="true"
                          className="h-1.5 w-1.5 shrink-0 rounded-[2px] bg-[var(--al-emerald)]"
                        />
                        <span>{content.reconcileButton}</span>
                      </button>
                    )}
                </div>

                {/* Hairline-anchored tabular KPI readout */}
                <dl className="mt-8 grid grid-cols-3 gap-6 border-t border-[var(--al-hairline)] pt-5">
                  <div>
                    <dt className="text-xs text-[var(--al-ink-muted)]">
                      {content.metrics.visibleBytes}
                    </dt>
                    <dd className="mt-1.5 font-mono text-xl font-medium text-[var(--al-ink)] tabular-nums">
                      {formatBytes(outcome.model_visible_bytes)}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-xs text-[var(--al-ink-muted)]">
                      {content.metrics.rawBytes}
                    </dt>
                    <dd className="mt-1.5 font-mono text-xl font-medium text-[var(--al-ink-muted)] tabular-nums">
                      {formatBytes(outcome.raw_payload_bytes)}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-xs text-[var(--al-ink-muted)]">
                      {content.metrics.sideEffects}
                    </dt>
                    <dd
                      className="mt-1.5 font-mono text-xl font-medium tabular-nums"
                      style={{
                        color:
                          outcome.side_effects_executed > 1 && !governed
                            ? 'var(--al-rose)'
                            : 'var(--al-ink)',
                      }}
                    >
                      {outcome.side_effects_executed}×
                    </dd>
                  </div>
                </dl>
              </div>
            </div>

            {/* Right column: SINGLE unified dual-zone monitor panel split by 1px horizontal hairline */}
            <div className="lg:col-span-7">
              <div className="al-instrument-panel overflow-hidden rounded-[6px]">
                {/* Zone 1: StructuredToolOutput JSON monitor */}
                <div className="flex items-center justify-between gap-4 border-b border-[var(--al-hairline)] bg-[var(--al-surface-header)] px-5 py-2.5 font-mono text-xs">
                  <span className="font-medium text-[var(--al-ink)]">
                    {content.outputTitle}
                  </span>
                  <span className="text-[11px] uppercase tracking-wider text-[var(--al-ink-subtle)]">
                    json
                  </span>
                </div>

                <div ref={jsonHeightRef} className="overflow-hidden">
                  <div ref={jsonMeasureRef} className="p-5">
                    <div
                      key={animateTyping ? 'typing' : `${scenario}-${governed}`}
                      className={
                        animateTyping
                          ? ''
                          : stepDir >= 0
                            ? 'al-stage-enter'
                            : 'al-stage-enter-reverse'
                      }
                    >
                      <TypewriterCode
                        code={formattedJson}
                        language="json"
                        streamKey={`${scenario}-${governed}-${streamVersion}`}
                        durationMs={340}
                        instant={!animateTyping}
                        wrap
                        className="text-[12.5px] leading-[1.68]"
                      />
                    </div>
                  </div>
                </div>

                {/* Zone 2: SHA-256 Trajectory Chain — flat tabular rows, zero nested rounded cards */}
                <div className="border-t border-[var(--al-hairline)]">
                  <div className="flex items-center justify-between gap-4 border-b border-[var(--al-hairline)] bg-[var(--al-surface-header)] px-5 py-2.5">
                    <h4 className="font-mono text-xs font-medium text-[var(--al-ink)]">
                      {content.evidenceTitle}
                    </h4>
                    <button
                      type="button"
                      onClick={() => {
                        const fresh = runScenarioSimulation(scenario, governed, 1);
                        setAttempt(1);
                        setOutcome(fresh);
                        setStreamVersion((v) => v + 1);
                        setChain(appendEvidenceEntry([], fresh, stampTime()));
                      }}
                      className="al-btn-secondary al-press inline-flex h-7 items-center gap-1.5 whitespace-nowrap rounded-[4px] px-2.5 font-mono text-[11px] font-medium"
                    >
                      <RotateCcw className="h-3 w-3 text-[var(--al-control-muted)]" strokeWidth={1.6} aria-hidden="true" />
                      <span>{content.clearChain}</span>
                    </button>
                  </div>

                  <div className="al-scroll overflow-x-auto overscroll-x-contain">
                    <div className="min-w-[480px] divide-y divide-[var(--al-hairline-subtle)]">
                      {visibleChain.map((entry) => {
                        const rowTone = toneForStatus(entry.status);
                        return (
                          <div
                            key={`${entry.seq}-${entry.event_hash}`}
                            className="al-trace-enter flex items-center justify-between gap-4 px-5 py-2.5 font-mono text-xs transition-colors duration-150 hover:bg-[var(--al-bg-elevated)]/40"
                          >
                            <div className="flex items-center gap-3">
                              <span className="w-7 text-[var(--al-ink-subtle)] tabular-nums">
                                #{String(entry.seq).padStart(2, '0')}
                              </span>
                              <span className="text-[var(--al-ink)]">
                                {entry.tool_name}
                              </span>
                              <span
                                className="inline-flex items-center gap-1.5 font-medium"
                                style={{ color: rowTone.color }}
                              >
                                <span
                                  aria-hidden="true"
                                  className="h-1.5 w-1.5 shrink-0 rounded-[2px]"
                                  style={{ backgroundColor: rowTone.color }}
                                />
                                <span>{entry.status}</span>
                              </span>
                            </div>

                            <div className="flex items-center gap-3.5 text-[11px] text-[var(--al-ink-muted)] tabular-nums">
                              <span>
                                {entry.prev_hash.slice(0, 6)} →{' '}
                                <strong className="font-medium text-[var(--al-ink)]">
                                  {entry.event_hash.slice(0, 10)}
                                </strong>
                              </span>
                              <span className="text-[var(--al-ink-subtle)]">
                                {entry.timestamp}
                              </span>
                            </div>
                          </div>
                        );
                      })}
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

export default BoundarySimulator;
