export type ThemeMode = 'dark' | 'light';

/**
 * Resolves the default theme from a local hour of the day (0–23).
 * Daytime (06:00–17:59) defaults to 'light'; evening/night (18:00–05:59) defaults to 'dark'.
 */
export function resolveThemeForHour(hour: number): ThemeMode {
  if (!Number.isFinite(hour)) return 'dark';
  const normalized = ((Math.floor(hour) % 24) + 24) % 24;
  return normalized >= 6 && normalized < 18 ? 'light' : 'dark';
}

/**
 * Returns the initial theme mode based on the user's current local time.
 */
export function getInitialTheme(date: Date = new Date()): ThemeMode {
  return resolveThemeForHour(date.getHours());
}
