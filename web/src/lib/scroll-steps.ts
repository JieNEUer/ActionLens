export interface StickyStepState {
  stepIndex: number;
  progress: number;
  inPinnedZone: boolean;
}

/**
 * Maps a sticky scroll-runway section's viewport rect into a discrete step index
 * and normalized progress [0..1].
 */
export function computeStickyStepIndex(
  sectionTop: number,
  sectionHeight: number,
  viewportHeight: number,
  stepCount: number,
  headerHeight = 56,
): StickyStepState {
  const safeSteps = Math.max(1, stepCount);
  const pinnedViewport = Math.max(1, viewportHeight - headerHeight);
  const travel = sectionHeight - pinnedViewport;

  if (travel <= 40) {
    return {
      stepIndex: 0,
      progress: 0,
      inPinnedZone: false,
    };
  }

  const scrolled = headerHeight - sectionTop;
  const progress = Math.min(1, Math.max(0, scrolled / travel));
  const rawIdx = Math.floor(progress * safeSteps);
  const stepIndex = Math.min(safeSteps - 1, Math.max(0, rawIdx));
  const inPinnedZone = scrolled >= -2 && scrolled <= travel + 2;

  return { stepIndex, progress, inPinnedZone };
}

/**
 * Stabilizes discrete step switching with a small hysteresis band around each
 * step boundary so gentle wheel or trackpad micro-reversals never flicker tabs.
 */
export function resolveStepWithHysteresis(
  currentStep: number,
  progress: number,
  stepCount: number,
  hysteresis = 0.04,
): number {
  const safeSteps = Math.max(1, stepCount);
  const clampedCurrent = Math.min(safeSteps - 1, Math.max(0, currentStep));
  const clampedProgress = Math.min(1, Math.max(0, progress));
  const scaled = clampedProgress * safeSteps;
  const raw = Math.min(safeSteps - 1, Math.max(0, Math.floor(scaled)));

  if (raw === clampedCurrent) return clampedCurrent;
  if (Math.abs(raw - clampedCurrent) > 1) return raw;

  const margin = Math.min(0.2, Math.max(0, hysteresis));
  if (raw > clampedCurrent) {
    // Require crossing past the upper boundary by `margin` of one step
    return scaled >= clampedCurrent + 1 + margin ? raw : clampedCurrent;
  }
  // Require crossing below the lower boundary by `margin` of one step
  return scaled <= clampedCurrent - margin ? raw : clampedCurrent;
}

/**
 * Computes the container scrollTop that places a sticky runway squarely inside
 * the requested step segment so manual tab clicks stay synchronized with scroll.
 */
export function computeStepTargetScrollTop(
  currentScrollTop: number,
  sectionTop: number,
  sectionHeight: number,
  viewportHeight: number,
  stepIndex: number,
  stepCount: number,
  headerHeight = 56,
): number {
  const safeSteps = Math.max(1, stepCount);
  const clampedStep = Math.min(safeSteps - 1, Math.max(0, stepIndex));
  const pinnedViewport = Math.max(1, viewportHeight - headerHeight);
  const travel = Math.max(0, sectionHeight - pinnedViewport);
  const sectionDocTop = currentScrollTop + sectionTop;

  if (travel <= 40) {
    return Math.max(0, sectionDocTop - headerHeight);
  }

  const targetProgress =
    clampedStep === 0
      ? 0.06
      : clampedStep === safeSteps - 1
        ? (safeSteps - 0.35) / safeSteps
        : (clampedStep + 0.45) / safeSteps;

  return Math.max(0, Math.round(sectionDocTop - headerHeight + targetProgress * travel));
}

export type CodeLanguage = 'python' | 'json' | 'bash';

export type CodeTokenType =
  | 'plain'
  | 'keyword'
  | 'decorator'
  | 'type'
  | 'function'
  | 'param'
  | 'string'
  | 'number'
  | 'boolean'
  | 'key'
  | 'comment'
  | 'flag'
  | 'command'
  | 'punctuation';

export interface CodeToken {
  type: CodeTokenType;
  text: string;
}

const PY_KEYWORDS = new Set([
  'from',
  'import',
  'def',
  'return',
  'class',
  'as',
  'if',
  'else',
  'for',
  'in',
  'with',
  'async',
  'await',
  'True',
  'False',
  'None',
]);

const PY_BUILTINS = new Set(['str', 'int', 'float', 'bool', 'dict', 'list', 'tuple', 'set', 'any']);

const BASH_COMMANDS = new Set([
  'pip',
  'actionlens',
  'install',
  'tickets',
  'list',
  'approve',
  'verify',
  'report',
  'gc',
  'export-eval',
]);

export function tokenizeCode(code: string, language: CodeLanguage): CodeToken[] {
  const tokens: CodeToken[] = [];
  let i = 0;
  const n = code.length;

  const push = (type: CodeTokenType, text: string) => {
    if (!text) return;
    const prev = tokens[tokens.length - 1];
    if (prev && prev.type === type) {
      prev.text += text;
    } else {
      tokens.push({ type, text });
    }
  };

  if (language === 'json') {
    while (i < n) {
      const ch = code[i];
      if (ch === '"') {
        let j = i + 1;
        while (j < n) {
          if (code[j] === '\\') j += 2;
          else if (code[j] === '"') {
            j++;
            break;
          } else {
            j++;
          }
        }
        const raw = code.slice(i, j);
        // Look ahead past whitespace for ':' to distinguish object keys from string values
        let k = j;
        while (k < n && (code[k] === ' ' || code[k] === '\t')) k++;
        push(code[k] === ':' ? 'key' : 'string', raw);
        i = j;
      } else if (/[-\d]/.test(ch) && (ch !== '-' || /\d/.test(code[i + 1] ?? ''))) {
        let j = i + 1;
        while (j < n && /[\d.eE+-]/.test(code[j])) j++;
        push('number', code.slice(i, j));
        i = j;
      } else if (code.startsWith('true', i) || code.startsWith('false', i) || code.startsWith('null', i)) {
        const word = code.startsWith('true', i)
          ? 'true'
          : code.startsWith('false', i)
            ? 'false'
            : 'null';
        push('boolean', word);
        i += word.length;
      } else if (/[{}[\]:,]/.test(ch)) {
        push('punctuation', ch);
        i++;
      } else {
        push('plain', ch);
        i++;
      }
    }
    return tokens;
  }

  if (language === 'bash') {
    while (i < n) {
      const ch = code[i];
      if (ch === '#') {
        let j = i;
        while (j < n && code[j] !== '\n') j++;
        push('comment', code.slice(i, j));
        i = j;
      } else if (ch === '$' && (i === 0 || code[i - 1] === '\n')) {
        push('decorator', '$');
        i++;
      } else if (ch === '"' || ch === "'") {
        let j = i + 1;
        while (j < n && code[j] !== ch) {
          if (code[j] === '\\') j += 2;
          else j++;
        }
        if (j < n) j++;
        push('string', code.slice(i, j));
        i = j;
      } else if (ch === '-' && /[a-zA-Z-]/.test(code[i + 1] ?? '') && (i === 0 || /\s/.test(code[i - 1]))) {
        let j = i + 1;
        while (j < n && /[a-zA-Z0-9_-]/.test(code[j])) j++;
        push('flag', code.slice(i, j));
        i = j;
      } else if (/[a-zA-Z_]/.test(ch)) {
        let j = i + 1;
        while (j < n && /[a-zA-Z0-9_.-]/.test(code[j])) j++;
        const word = code.slice(i, j);
        push(BASH_COMMANDS.has(word) ? 'command' : 'plain', word);
        i = j;
      } else {
        push('plain', ch);
        i++;
      }
    }
    return tokens;
  }

  // Python
  while (i < n) {
    const ch = code[i];
    if (ch === '#') {
      let j = i;
      while (j < n && code[j] !== '\n') j++;
      push('comment', code.slice(i, j));
      i = j;
    } else if (ch === '@') {
      let j = i + 1;
      while (j < n && /[a-zA-Z0-9_.]/.test(code[j])) j++;
      push('decorator', code.slice(i, j));
      i = j;
    } else if (ch === '"' || ch === "'") {
      let j = i + 1;
      while (j < n && code[j] !== ch) {
        if (code[j] === '\\') j += 2;
        else j++;
      }
      if (j < n) j++;
      push('string', code.slice(i, j));
      i = j;
    } else if (/\d/.test(ch) && (i === 0 || !/[a-zA-Z_]/.test(code[i - 1]))) {
      let j = i + 1;
      while (j < n && /[\d._]/.test(code[j])) j++;
      push('number', code.slice(i, j));
      i = j;
    } else if (/[a-zA-Z_]/.test(ch)) {
      let j = i + 1;
      while (j < n && /[a-zA-Z0-9_]/.test(code[j])) j++;
      const word = code.slice(i, j);
      if (word === 'True' || word === 'False' || word === 'None') {
        push('boolean', word);
      } else if (PY_KEYWORDS.has(word)) {
        push('keyword', word);
      } else if (PY_BUILTINS.has(word) || (/^[A-Z][A-Za-z0-9_]*$/.test(word) && !/^[A-Z0-9_]+$/.test(word))) {
        push('type', word);
      } else if (/^[A-Z][A-Z0-9_]+$/.test(word)) {
        push('number', word);
      } else {
        // Look ahead for '(' (function/method call) or '=' (keyword argument)
        let k = j;
        while (k < n && code[k] === ' ') k++;
        if (code[k] === '(') {
          push('function', word);
        } else if (code[k] === '=' && code[k + 1] !== '=') {
          push('param', word);
        } else {
          push('plain', word);
        }
      }
      i = j;
    } else if (/[()[\]{}:,=]/.test(ch)) {
      push('punctuation', ch);
      i++;
    } else {
      push('plain', ch);
      i++;
    }
  }

  return tokens;
}

/**
 * Slices a token list cleanly at `visibleChars` characters for typewriter rendering.
 */
export function sliceTokens(tokens: CodeToken[], visibleChars: number): CodeToken[] {
  if (visibleChars <= 0) return [];
  const out: CodeToken[] = [];
  let remaining = visibleChars;
  for (let i = 0; i < tokens.length && remaining > 0; i++) {
    const tok = tokens[i];
    if (tok.text.length <= remaining) {
      out.push(tok);
      remaining -= tok.text.length;
    } else {
      out.push({ type: tok.type, text: tok.text.slice(0, remaining) });
      remaining = 0;
    }
  }
  return out;
}

export function inferLanguageFromFilename(filename: string): CodeLanguage {
  if (filename.endsWith('.sh') || filename.endsWith('.bash')) return 'bash';
  if (filename.endsWith('.json')) return 'json';
  return 'python';
}
