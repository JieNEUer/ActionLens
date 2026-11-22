import test from 'node:test';
import assert from 'node:assert/strict';
import { getInitialTheme, resolveThemeForHour } from './theme';

test('resolveThemeForHour returns light during daytime (06:00 through 17:59)', () => {
  assert.equal(resolveThemeForHour(6), 'light');
  assert.equal(resolveThemeForHour(9), 'light');
  assert.equal(resolveThemeForHour(12), 'light');
  assert.equal(resolveThemeForHour(17), 'light');
  assert.equal(resolveThemeForHour(17.9), 'light');
});

test('resolveThemeForHour returns dark during evening and early morning (18:00 through 05:59)', () => {
  assert.equal(resolveThemeForHour(18), 'dark');
  assert.equal(resolveThemeForHour(21), 'dark');
  assert.equal(resolveThemeForHour(23), 'dark');
  assert.equal(resolveThemeForHour(0), 'dark');
  assert.equal(resolveThemeForHour(5), 'dark');
  assert.equal(resolveThemeForHour(5.99), 'dark');
});

test('resolveThemeForHour normalizes wraparound hours and invalid inputs safely', () => {
  assert.equal(resolveThemeForHour(24), 'dark');
  assert.equal(resolveThemeForHour(30), 'light');
  assert.equal(resolveThemeForHour(-1), 'dark');
  assert.equal(resolveThemeForHour(Number.NaN), 'dark');
});

test('getInitialTheme derives theme directly from the provided Date local hour', () => {
  const morning = new Date(2026, 10, 21, 10, 30, 0);
  const night = new Date(2026, 10, 21, 21, 15, 0);
  assert.equal(getInitialTheme(morning), 'light');
  assert.equal(getInitialTheme(night), 'dark');
});
