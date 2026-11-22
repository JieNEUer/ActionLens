# ActionLens Visual Contract (DESIGN.md)

## Visual World & Register
- Direction: Swiss Technical Instrument / Precision Optical Workbench (Persuade + Technical Operate).
- Reference bar: Linear, Zed, Vercel Geist, Dieter Rams technical instrumentation.
- Signature primitive: 1px architectural hairline grids, corner reticle marks (+), flat single-elevation panels, living optical motion.

## Hard Bans (Anti-Slop Floor)
- NEVER use pill buttons (`border-radius: 9999px`) on CTAs, tabs, copy controls, or segmented switches.
- NEVER combine a 1px border with a wide soft `box-shadow` (no ghost cards).
- NEVER nest rounded cards inside rounded cards (flatten with 1px hairlines and spacing).
- NEVER use colored left/right accent stripes thicker than 1px on list items or callouts.
- NEVER add decorative section counters (`01 / 04`, `01 / 05`) on non-sequential feature tabs.
- NEVER color only the second line of an H1 in purple/indigo gradient or periwinkle.
- NEVER ship raw browser default focus rings; use custom `:focus-visible` rings.

## Geometry & Elevation
- Radius scale: `--al-r-xs: 2px` (badges/dots/indicators), `--al-r-sm: 4px` (buttons/inputs/tabs/segmented controls), `--al-r-md: 6px` (panels/IDE workbench).
- Light mode: canvas `#FAFAFB`, surface `#FFFFFF`, hairline `#DCE1E8`, ink `#111318`, muted `#4B5563` (zero drop shadow).
- Dark mode: canvas `#0A0C10`, surface `#10131A`, hairline `#1F2633`, ink `#E6EAF2`, muted `#94A3B8` (1px top specular highlight `rgba(255,255,255,0.08)`).
- Accent: Optical Cobalt (`#1D4ED8` light / `#60A5FA` dark). Status colors strictly for 6px dots, semantic text, and 1px thin borders.

## Typography & Micro-Interactions
- Keep serif display H1/H2 (`Fraunces` / `Noto Serif SC`) + clean sans body (`DM Sans` / `Noto Sans SC`) + monospace code/telemetry (`IBM Plex Mono`).
- Apply `font-variant-numeric: tabular-nums` on all byte counts, hashes, timestamps, and KPI figures.
- Transitions: `150–200ms cubic-bezier(0.22, 1, 0.36, 1)`. Active button press: `scale(0.98)` at `120ms ease-out`. Preserve all existing motion systems (`ParticleScroll`, `ActionLensGrid`, `PixelToggle`, `TypewriterCode`, `useViscousIndicator`, `useSmoothHeight`, `useBidirectionalReveal`).
