import { useEffect, useMemo, useRef, useState } from 'react';
import {
  sliceTokens,
  tokenizeCode,
  type CodeLanguage,
  type CodeTokenType,
} from '../../lib/scroll-steps';

export interface TypewriterCodeProps {
  code: string;
  language: CodeLanguage;
  /** Optional trigger key — changing code or streamKey replays the refined typewriter sweep. */
  streamKey?: string;
  /** Target completion duration in milliseconds (default 520ms for crisp, non-sluggish cadence). */
  durationMs?: number;
  /** Render full syntax-highlighted code immediately without typewriter wipe (ideal for scroll stepping). */
  instant?: boolean;
  className?: string;
  wrap?: boolean;
}

const TOKEN_CLASSES: Record<CodeTokenType, string> = {
  plain: 'text-[var(--al-code-ink)]',
  keyword: 'text-[var(--al-code-keyword)] font-medium',
  decorator: 'text-[var(--al-code-decorator)] font-medium',
  type: 'text-[var(--al-code-type)]',
  function: 'text-[var(--al-code-fn)]',
  param: 'text-[var(--al-code-param)]',
  string: 'text-[var(--al-code-string)]',
  number: 'text-[var(--al-code-number)]',
  boolean: 'text-[var(--al-code-number)] font-medium',
  key: 'text-[var(--al-code-key)]',
  comment: 'text-[var(--al-code-muted)] italic',
  flag: 'text-[var(--al-code-decorator)]',
  command: 'text-[var(--al-code-fn)] font-medium',
  punctuation: 'text-[var(--al-code-muted)]',
};

/**
 * High-craft syntax-highlighted typewriter code surface.
 * Reserves exact full-block height via CSS grid stacking so there is zero layout
 * shift while typing, skips leading indentation pauses, and settles with a
 * softly fading optical caret.
 */
export function TypewriterCode({
  code,
  language,
  streamKey,
  durationMs = 520,
  instant = false,
  className = '',
  wrap = false,
}: TypewriterCodeProps) {
  const tokens = useMemo(() => tokenizeCode(code, language), [code, language]);
  const totalChars = code.length;
  const trigger = streamKey ?? code;

  const [visibleChars, setVisibleChars] = useState(totalChars);
  const [showCaret, setShowCaret] = useState(false);
  const mountedOnceRef = useRef(false);

  useEffect(() => {
    const prefersReduced =
      typeof window !== 'undefined' &&
      window.matchMedia('(prefers-reduced-motion: reduce)').matches;

    // On first mount, reduced motion, or scroll-driven instant mode, render full
    // highlighted code immediately with zero blank-box flash.
    if (instant || prefersReduced || !mountedOnceRef.current) {
      mountedOnceRef.current = true;
      setVisibleChars(totalChars);
      setShowCaret(false);
      return;
    }

    let raf = 0;
    let fadeTimer = 0;
    const startTime = performance.now();
    // Scale duration slightly by length while staying within [340ms, durationMs + 180ms]
    const targetDuration = Math.min(
      durationMs + 180,
      Math.max(320, Math.min(durationMs, totalChars * 2.2)),
    );

    setVisibleChars(0);
    setShowCaret(true);

    const tick = (now: number) => {
      const elapsed = now - startTime;
      const rawP = Math.min(1, elapsed / targetDuration);
      // Smooth ease-out curve so opening lines appear briskly and closing lines settle gracefully
      const eased = 1 - Math.pow(1 - rawP, 1.85);
      let nextChars = Math.min(totalChars, Math.ceil(eased * totalChars));

      // Skip past leading whitespace immediately so indentation never stutters
      while (
        nextChars < totalChars &&
        (code[nextChars] === ' ' || code[nextChars] === '\t')
      ) {
        nextChars++;
      }

      setVisibleChars(nextChars);

      if (rawP < 1 && nextChars < totalChars) {
        raf = requestAnimationFrame(tick);
      } else {
        setVisibleChars(totalChars);
        fadeTimer = window.setTimeout(() => setShowCaret(false), 420);
      }
    };

    raf = requestAnimationFrame(tick);

    return () => {
      if (raf) cancelAnimationFrame(raf);
      if (fadeTimer) window.clearTimeout(fadeTimer);
    };
  }, [code, durationMs, instant, totalChars, trigger]);

  const effectiveVisible = instant ? totalChars : visibleChars;
  const visibleTokens = useMemo(
    () => (effectiveVisible >= totalChars ? tokens : sliceTokens(tokens, effectiveVisible)),
    [tokens, totalChars, effectiveVisible],
  );

  const wrapClass = wrap ? 'whitespace-pre-wrap break-words' : 'whitespace-pre';

  return (
    <div className="grid">
      {/* Invisible height-reservation layer prevents any layout jump while typing */}
      <pre
        aria-hidden="true"
        className={`pointer-events-none invisible col-start-1 row-start-1 select-none font-mono ${wrapClass} ${className}`}
      >
        <code>{code}</code>
      </pre>

      {/* Active syntax-highlighted typewriter layer */}
      <pre
        className={`col-start-1 row-start-1 font-mono ${wrapClass} ${className}`}
      >
        <code>
          {visibleTokens.map((tok, idx) => (
            <span key={idx} className={TOKEN_CLASSES[tok.type]}>
              {tok.text}
            </span>
          ))}
          {showCaret ? (
            <span
              aria-hidden="true"
              className="ml-[1px] inline-block h-[1.12em] w-[2px] translate-y-[0.16em] bg-[var(--al-accent)] shadow-[0_0_8px_var(--al-accent)] transition-opacity duration-300"
            />
          ) : null}
        </code>
      </pre>
    </div>
  );
}

export default TypewriterCode;
