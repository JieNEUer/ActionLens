import { useMemo, type MouseEvent } from 'react';
import { ArrowUpRight } from 'lucide-react';
import type { Lang, SiteContent } from '../data/content';
import { scrollToSectionId } from '../lib/useScrollReveal';
import { PixelToggle } from './motion/PixelToggle';

export interface TopBarProps {
  nav: SiteContent['nav'];
  theme: 'dark' | 'light';
  onThemeChange: (next: 'dark' | 'light') => void;
  lang: Lang;
  onLangChange: (next: Lang) => void;
}

export function TopBar({
  nav,
  theme,
  onThemeChange,
  lang,
  onLangChange,
}: TopBarProps) {
  const toggleOptions = useMemo(
    () => ({
      checked: theme === 'light',
      transparent: true,
      switchScale: 0.9,
      sound: true,
      ariaLabel: nav.themeAria,
      onCheckedChange: (isDay: boolean) => {
        onThemeChange(isDay ? 'light' : 'dark');
      },
    }),
    [theme, nav.themeAria, onThemeChange]
  );

  const handleAnchor = (id: string) => (e: MouseEvent<HTMLAnchorElement>) => {
    e.preventDefault();
    scrollToSectionId(id);
  };

  return (
    <header className="al-nav-bar sticky top-0 z-40 h-14">
      <div className="mx-auto flex h-full max-w-6xl items-center justify-between gap-4 px-5 sm:px-8">
        {/* Left: minimal pixel-aperture wordmark */}
        <a
          href="#top"
          onClick={handleAnchor('top')}
          className="inline-flex shrink-0 items-center gap-2.5 rounded-[4px] py-1 text-[16px] font-medium tracking-tight text-[var(--al-ink)] transition-opacity duration-150 hover:opacity-80"
        >
          <span
            aria-hidden="true"
            className="grid h-4 w-4 grid-cols-3 grid-rows-3 gap-[2px]"
          >
            <span className="bg-[var(--al-accent)]" />
            <span className="bg-[var(--al-ink)] opacity-20" />
            <span className="bg-[var(--al-accent)]" />
            <span className="bg-[var(--al-ink)] opacity-20" />
            <span className="bg-[var(--al-amber)]" />
            <span className="bg-[var(--al-ink)] opacity-20" />
            <span className="bg-[var(--al-accent)]" />
            <span className="bg-[var(--al-ink)] opacity-20" />
            <span className="bg-[var(--al-accent)]" />
          </span>
          <span className="al-display whitespace-nowrap">ActionLens</span>
        </a>

        {/* Center: crisp architectural navigation links */}
        <nav
          aria-label="Primary"
          className="hidden items-center gap-8 text-[13px] font-normal text-[var(--al-ink-muted)] md:flex"
        >
          <a
            href="#simulator"
            onClick={handleAnchor('simulator')}
            className="whitespace-nowrap rounded-[2px] py-1 transition-colors duration-150 hover:text-[var(--al-ink)]"
          >
            {nav.simulator}
          </a>
          <a
            href="#architecture"
            onClick={handleAnchor('architecture')}
            className="whitespace-nowrap rounded-[2px] py-1 transition-colors duration-150 hover:text-[var(--al-ink)]"
          >
            {nav.architecture}
          </a>
          <a
            href="#workbench"
            onClick={handleAnchor('workbench')}
            className="whitespace-nowrap rounded-[2px] py-1 transition-colors duration-150 hover:text-[var(--al-ink)]"
          >
            {nav.code}
          </a>
          <a
            href="#boundaries"
            onClick={handleAnchor('boundaries')}
            className="whitespace-nowrap rounded-[2px] py-1 transition-colors duration-150 hover:text-[var(--al-ink)]"
          >
            {nav.boundaries}
          </a>
        </nav>

        {/* Right: compact chamfered WebGL2 PixelToggle + EN/中文 + 4px bordered GitHub */}
        <div className="flex shrink-0 items-center gap-2 sm:gap-3">
          <div className="flex h-8 w-[56px] shrink-0 items-center justify-center sm:w-[60px]">
            <PixelToggle className="w-full" options={toggleOptions} />
          </div>

          <button
            type="button"
            onClick={() => onLangChange(lang === 'zh' ? 'en' : 'zh')}
            aria-label="Switch language"
            className="al-press inline-flex h-8 shrink-0 items-center justify-center whitespace-nowrap rounded-[4px] border border-[var(--al-hairline)] bg-[var(--al-btn-bg)]/70 px-2.5 font-mono text-xs font-medium text-[var(--al-control-muted)] hover:border-[var(--al-btn-border-hover)] hover:bg-[var(--al-btn-bg-hover)] hover:text-[var(--al-ink)]"
          >
            {lang === 'zh' ? 'EN' : '中文'}
          </button>

          <a
            href="https://github.com/JieNEUer/ActionLens"
            target="_blank"
            rel="noreferrer"
            className="al-btn-secondary al-press inline-flex h-8 shrink-0 items-center gap-1.5 whitespace-nowrap rounded-[4px] px-3 text-xs font-medium"
          >
            <span>{nav.github}</span>
            <ArrowUpRight className="h-3.5 w-3.5 text-[var(--al-control-muted)]" strokeWidth={1.6} aria-hidden="true" />
          </a>
        </div>
      </div>
    </header>
  );
}

export default TopBar;
