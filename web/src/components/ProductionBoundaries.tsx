import { ArrowUpRight } from 'lucide-react';
import type { SiteContent } from '../data/content';
import { useBidirectionalReveal } from '../lib/useScrollReveal';

export interface ProductionBoundariesProps {
  content: SiteContent['boundaries'];
  theme: 'dark' | 'light';
}

export function ProductionBoundaries({
  content,
}: ProductionBoundariesProps) {
  const revealRef = useBidirectionalReveal<HTMLDivElement>();

  return (
    <>
      <section
        id="boundaries"
        className="relative scroll-mt-14 border-t border-[var(--al-hairline)] py-24 sm:py-32"
      >
        <div ref={revealRef} className="mx-auto max-w-6xl px-5 sm:px-8">
          <div className="max-w-xl">
            <h2 className="al-headline text-3xl font-medium leading-tight text-[var(--al-ink)] sm:text-[2.35rem]">
              {content.title}
            </h2>
          </div>

          {/* Swiss annual-report 4-column hairline KPI grid with harmonized numeral + unit baseline */}
          <dl className="mt-14 grid grid-cols-2 gap-x-8 gap-y-10 lg:grid-cols-4">
            {content.specs.map((spec) => (
              <div
                key={spec.label}
                className="border-t border-[var(--al-hairline)] pt-5"
              >
                <dd className="flex items-baseline font-mono text-3xl font-semibold tracking-tight text-[var(--al-ink)] tabular-nums sm:text-[2.25rem]">
                  <span>{spec.value}</span>
                  {spec.unit ? (
                    <span className="ml-1.5 font-sans text-[0.52em] font-medium tracking-normal text-[var(--al-ink-muted)]">
                      {spec.unit}
                    </span>
                  ) : null}
                </dd>
                <dt className="mt-2.5 text-sm text-[var(--al-ink-muted)]">
                  {spec.label}
                </dt>
              </div>
            ))}
          </dl>

          {/* Hairline-anchored three-column honest non-goals */}
          <div className="mt-24">
            <h3 className="font-mono text-xs font-medium uppercase tracking-wider text-[var(--al-ink-muted)]">
              {content.honestyHeading}
            </h3>

            <div className="mt-6 grid grid-cols-1 gap-10 md:grid-cols-3 md:gap-10">
              {content.honestyItems.map((item) => (
                <div
                  key={item.title}
                  className="border-t border-[var(--al-hairline)] pt-5"
                >
                  <h4 className="al-display text-lg font-medium text-[var(--al-ink)]">
                    {item.title}
                  </h4>
                  <p className="mt-2.5 text-sm leading-[1.72] text-[var(--al-ink-muted)]">
                    {item.body}
                  </p>
                </div>
              ))}
            </div>
          </div>
        </div>
      </section>

      <footer className="border-t border-[var(--al-hairline)] py-12">
        <div className="mx-auto flex max-w-6xl flex-col gap-6 px-5 sm:flex-row sm:items-center sm:justify-between sm:px-8">
          <p className="font-mono text-xs text-[var(--al-ink-muted)] tabular-nums">
            ActionLens · v1.5.5
          </p>

          <div className="flex flex-wrap items-center gap-6 text-xs text-[var(--al-ink-muted)]">
            <a
              href="https://github.com/JieNEUer/ActionLens"
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1 rounded-[2px] transition-colors duration-150 hover:text-[var(--al-ink)]"
            >
              <span>{content.footerLinks.repo}</span>
              <ArrowUpRight className="h-3 w-3" strokeWidth={1.6} aria-hidden="true" />
            </a>
            <a
              href="https://pypi.org/project/actionlens/"
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1 rounded-[2px] transition-colors duration-150 hover:text-[var(--al-ink)]"
            >
              <span>{content.footerLinks.pypi}</span>
              <ArrowUpRight className="h-3 w-3" strokeWidth={1.6} aria-hidden="true" />
            </a>
            <a
              href="https://github.com/JieNEUer/ActionLens/issues"
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1 rounded-[2px] transition-colors duration-150 hover:text-[var(--al-ink)]"
            >
              <span>{content.footerLinks.issues}</span>
              <ArrowUpRight className="h-3 w-3" strokeWidth={1.6} aria-hidden="true" />
            </a>
            <span className="font-mono text-[var(--al-ink-subtle)]">
              {content.footerLinks.license}
            </span>
          </div>
        </div>
      </footer>
    </>
  );
}

export default ProductionBoundaries;
