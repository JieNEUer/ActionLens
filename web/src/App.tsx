/**
 * @license
 * SPDX-License-Identifier: Apache-2.0
 */
import { useEffect, useState } from 'react';
import { ArchitecturePlane } from './components/ArchitecturePlane';
import { BoundarySimulator } from './components/BoundarySimulator';
import { CodeWorkbench } from './components/CodeWorkbench';
import { HeroSection } from './components/HeroSection';
import { ProductionBoundaries } from './components/ProductionBoundaries';
import { TopBar } from './components/TopBar';
import { ParticleScroll } from './components/motion/ParticleScroll';
import { SITE_CONTENT, type Lang } from './data/content';
import { getInitialTheme, type ThemeMode } from './lib/theme';

export default function App() {
  const [theme, setTheme] = useState<ThemeMode>(() => getInitialTheme());
  const [lang, setLang] = useState<Lang>('zh');
  const [pulseState, setPulseState] = useState<{
    count: number;
    tone: 'accent' | 'emerald' | 'amber' | 'rose';
  }>({ count: 0, tone: 'accent' });

  useEffect(() => {
    const root = document.documentElement;
    if (theme === 'dark') {
      root.classList.add('dark');
    } else {
      root.classList.remove('dark');
    }
    root.dataset.theme = theme;
  }, [theme]);

  useEffect(() => {
    document.documentElement.lang = lang === 'zh' ? 'zh-CN' : 'en';
  }, [lang]);

  const content = SITE_CONTENT[lang];

  const handlePulse = (tone: 'accent' | 'emerald' | 'amber' | 'rose') => {
    setPulseState((prev) => ({ count: prev.count + 1, tone }));
  };

  return (
    <ParticleScroll
      point={0.78}
      band={200}
      topInset={56}
      settle={0.32}
      smoothing={0.14}
      className="relative h-dvh overflow-hidden bg-[var(--al-bg)] text-[var(--al-ink)] selection:bg-[var(--al-accent-soft)] selection:text-[var(--al-accent)]"
    >
      <TopBar
        nav={content.nav}
        theme={theme}
        onThemeChange={setTheme}
        lang={lang}
        onLangChange={setLang}
      />

      <main>
        <HeroSection
          content={content.hero}
          theme={theme}
          pulseTrigger={pulseState.count}
          pulseTone={pulseState.tone}
        />

        <BoundarySimulator
          content={content.simulator}
          lang={lang}
          theme={theme}
          onPulse={handlePulse}
        />

        <ArchitecturePlane content={content.architecture} theme={theme} />

        <CodeWorkbench content={content.workbench} theme={theme} />

        <ProductionBoundaries content={content.boundaries} theme={theme} />
      </main>
    </ParticleScroll>
  );
}
