/*!
 * ActionLens Optical ASCII-Pixel Field
 * Character-grid wake diffusion, pointer avoidance, and splash wave mechanics adapted from:
 * ASCII Sharks — https://github.com/stackedlol/ascii-sharks (MIT License, Copyright (c) 2026 drewdi).
 */
import { useEffect, useRef } from 'react';

export interface ActionLensGridProps {
  theme: 'dark' | 'light';
  /** Incrementing counter that triggers a governance pulse wave across the optical boundary. */
  pulseTrigger?: number;
  /** Optional tone for the triggered pulse ('accent' | 'emerald' | 'amber' | 'rose'). */
  pulseTone?: 'accent' | 'emerald' | 'amber' | 'rose';
  className?: string;
}

interface Packet {
  x: number;
  y: number;
  vx: number;
  vy: number;
  phase: number;
  kind: 0 | 1 | 2;
  energy: number;
}

interface Ripple {
  x: number;
  y: number;
  radius: number;
  maxRadius: number;
  life: number;
  tone: 'accent' | 'emerald' | 'amber' | 'rose';
}

const GLYPHS_IDLE = ['·', '·', '·', '∙', ':', '˙'];
const GLYPHS_ACTIVE = ['·', ':', '+', '×', '▪', '▫', '□', '■'];
const PACKET_CHARS = ['◈', '▪', '▫'];

function hash2(x: number, y: number): number {
  let h = Math.imul(x | 0, 374761393) ^ Math.imul(y | 0, 668265263);
  h = Math.imul(h ^ (h >>> 13), 1274126177);
  h ^= h >>> 16;
  return (h >>> 0) / 4294967296;
}

export function ActionLensGrid({
  theme,
  pulseTrigger = 0,
  pulseTone = 'accent',
  className = '',
}: ActionLensGridProps) {
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const themeRef = useRef(theme);
  const ripplesRef = useRef<Ripple[]>([]);
  const sizeRef = useRef({ w: 0, h: 0 });

  useEffect(() => {
    themeRef.current = theme;
  }, [theme]);

  useEffect(() => {
    if (pulseTrigger <= 0) return;
    const { w, h } = sizeRef.current;
    if (!w || !h) return;
    ripplesRef.current.push({
      x: w * 0.62,
      y: h * 0.48,
      radius: 12,
      maxRadius: Math.max(w, h) * 0.52,
      life: 1,
      tone: pulseTone,
    });
  }, [pulseTrigger, pulseTone]);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext('2d', { alpha: true });
    if (!ctx) return;

    const motionQuery = window.matchMedia('(prefers-reduced-motion: reduce)');
    let reduced = motionQuery.matches;
    let visible = true;
    let raf = 0;
    let last = 0;
    let time = 0;

    let width = 0;
    let height = 0;
    let dpr = 1;
    let cols = 0;
    let rows = 0;
    const cellW = 22;
    const cellH = 26;

    let wake = new Float32Array(0);
    let wakeNext = new Float32Array(0);
    const packets: Packet[] = [];
    const pointer = { x: 0, y: 0, active: false };

    function seedPackets() {
      packets.length = 0;
      const count = Math.max(12, Math.min(24, Math.round((width * height) / 48000)));
      for (let i = 0; i < count; i++) {
        packets.push({
          x: (hash2(i, 11) * width) || 10,
          y: (0.1 + hash2(i, 29) * 0.8) * height,
          vx: 26 + hash2(i, 47) * 34,
          vy: (hash2(i, 61) - 0.5) * 10,
          phase: hash2(i, 79) * Math.PI * 2,
          kind: (i % 3) as 0 | 1 | 2,
          energy: 0.65 + hash2(i, 97) * 0.35,
        });
      }
    }

    function resize() {
      if (!canvas) return;
      const rect = canvas.getBoundingClientRect();
      const nextW = Math.max(1, Math.round(rect.width));
      const nextH = Math.max(1, Math.round(rect.height));
      const nextDpr = Math.min(window.devicePixelRatio || 1, 1.5);
      if (nextW === width && nextH === height && nextDpr === dpr) return;

      width = nextW;
      height = nextH;
      dpr = nextDpr;
      sizeRef.current = { w: width, h: height };

      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);

      cols = Math.max(1, Math.ceil(width / cellW));
      rows = Math.max(1, Math.ceil(height / cellH));
      wake = new Float32Array(cols * rows);
      wakeNext = new Float32Array(cols * rows);
      seedPackets();
      drawFrame(0);
    }

    function stampWake(px: number, py: number, amount: number, radiusCells = 1) {
      const cx = Math.floor(px / cellW);
      const cy = Math.floor(py / cellH);
      for (let dy = -radiusCells; dy <= radiusCells; dy++) {
        const r = cy + dy;
        if (r < 0 || r >= rows) continue;
        for (let dx = -radiusCells; dx <= radiusCells; dx++) {
          const c = cx + dx;
          if (c < 0 || c >= cols) continue;
          const dist = Math.hypot(dx, dy);
          if (dist > radiusCells + 0.35) continue;
          const falloff = 1 - dist / (radiusCells + 0.5);
          const idx = r * cols + c;
          wake[idx] = Math.min(1.2, wake[idx] + amount * falloff);
        }
      }
    }

    function toneRgb(tone: Ripple['tone'], isDark: boolean): [number, number, number] {
      if (tone === 'emerald') return isDark ? [52, 211, 153] : [21, 128, 61];
      if (tone === 'amber') return isDark ? [251, 191, 36] : [180, 83, 9];
      if (tone === 'rose') return isDark ? [248, 113, 113] : [185, 28, 28];
      return isDark ? [96, 165, 250] : [29, 78, 216];
    }

    function stepPhysics(dt: number) {
      time += dt;
      const lensX = width * 0.62;

      // Diffuse & decay wake grid
      const decay = Math.exp(-dt * 2.4);
      for (let r = 0; r < rows; r++) {
        const rowOffset = r * cols;
        for (let c = 0; c < cols; c++) {
          const idx = rowOffset + c;
          let sum = wake[idx] * 0.62;
          let count = 0.62;
          if (c > 0) {
            sum += wake[idx - 1] * 0.095;
            count += 0.095;
          }
          if (c + 1 < cols) {
            sum += wake[idx + 1] * 0.095;
            count += 0.095;
          }
          if (r > 0) {
            sum += wake[idx - cols] * 0.095;
            count += 0.095;
          }
          if (r + 1 < rows) {
            sum += wake[idx + cols] * 0.095;
            count += 0.095;
          }
          wakeNext[idx] = (sum / count) * decay;
        }
      }
      const swap = wake;
      wake = wakeNext;
      wakeNext = swap;

      // Pointer repulsion & wake
      if (pointer.active) {
        stampWake(pointer.x, pointer.y, 0.42, 2);
      }

      // Advance autonomous tool-call packets
      for (const p of packets) {
        p.phase += dt * 2.2;
        const dxToLens = Math.abs(p.x - lensX);
        const insideLens = dxToLens < 68;

        // Subtle wave drift on left; stabilized horizontal trajectory after passing the lens
        const driftY = p.x < lensX ? Math.sin(p.phase + p.x * 0.008) * 14 : Math.sin(p.phase) * 2.2;
        let ax = 0;
        let ay = (driftY - p.vy) * (p.x < lensX ? 1.8 : 4.2);

        if (pointer.active) {
          const dx = p.x - pointer.x;
          const dy = p.y - pointer.y;
          const dist = Math.hypot(dx, dy);
          if (dist < 135 && dist > 1) {
            const force = ((1 - dist / 135) ** 2) * 320;
            ax += (dx / dist) * force;
            ay += (dy / dist) * force;
          }
        }

        const speedTarget = insideLens ? 18 : p.x > lensX ? 44 : 34;
        ax += (speedTarget - p.vx) * 2.4;

        p.vx += ax * dt;
        p.vy += ay * dt;
        p.x += p.vx * dt;
        p.y += p.vy * dt;

        if (p.x > width + 24) {
          p.x = -16;
          p.y = (0.12 + hash2(Math.floor(time * 10), Math.floor(p.phase * 100)) * 0.76) * height;
          p.vy = 0;
        }
        if (p.y < 24) p.y = 24;
        if (p.y > height - 24) p.y = height - 24;

        stampWake(p.x, p.y, insideLens ? 0.58 : 0.28, insideLens ? 2 : 1);
      }

      // Update ripples
      const ripples = ripplesRef.current;
      for (let i = ripples.length - 1; i >= 0; i--) {
        const rp = ripples[i];
        rp.radius += dt * 360;
        rp.life = Math.max(0, 1 - rp.radius / rp.maxRadius);
        if (rp.life <= 0.01) {
          ripples.splice(i, 1);
        }
      }
    }

    function drawFrame(dt: number) {
      if (!ctx || !width || !height) return;
      if (dt > 0 && !reduced) {
        stepPhysics(dt);
      }

      const isDark = themeRef.current === 'dark';
      ctx.save();
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, width, height);

      const lensX = width * 0.62;
      const baseInk = isDark ? [148, 163, 184] : [75, 85, 99];
      const accentInk = isDark ? [96, 165, 250] : [29, 78, 216];
      const warmInk = isDark ? [251, 191, 36] : [180, 83, 9];

      // Subtle optical aperture field gradient (calibrated, non-nebula)
      const glow = ctx.createRadialGradient(lensX, height * 0.46, 10, lensX, height * 0.46, Math.max(width * 0.30, 240));
      if (isDark) {
        glow.addColorStop(0, 'rgba(96, 165, 250, 0.065)');
        glow.addColorStop(0.55, 'rgba(96, 165, 250, 0.018)');
        glow.addColorStop(1, 'rgba(10, 12, 16, 0)');
      } else {
        glow.addColorStop(0, 'rgba(29, 78, 216, 0.055)');
        glow.addColorStop(0.55, 'rgba(180, 83, 9, 0.018)');
        glow.addColorStop(1, 'rgba(250, 250, 251, 0)');
      }
      ctx.fillStyle = glow;
      ctx.fillRect(0, 0, width, height);

      ctx.font = '500 11px "IBM Plex Mono", ui-monospace, monospace';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';

      const ripples = ripplesRef.current;

      for (let r = 0; r < rows; r++) {
        const y = r * cellH + cellH * 0.5;
        const edgeY = Math.min(y / 96, (height - y) / 110, 1);
        if (edgeY <= 0.04) continue;

        for (let c = 0; c < cols; c++) {
          const x = c * cellW + cellW * 0.5;
          const edgeX = Math.min(x / 84, (width - x) / 84, 1);
          const edgeMask = Math.max(0, Math.min(1, edgeX * edgeY));
          if (edgeMask <= 0.05) continue;

          const idx = r * cols + c;
          const energy = wake[idx];
          const lensDist = Math.abs(x - lensX);
          const lensBand = Math.max(0, 1 - lensDist / 76);

          // Caustic twinkle
          const seed = hash2(c, r);
          const wave = 0.5 + 0.5 * Math.sin(time * (0.9 + seed * 1.4) + seed * 19.3 + c * 0.18 - r * 0.12);

          // Ripple contribution
          let rippleBoost = 0;
          let rippleColor: [number, number, number] | null = null;
          for (const rp of ripples) {
            const dist = Math.hypot(x - rp.x, y - rp.y);
            const ring = Math.max(0, 1 - Math.abs(dist - rp.radius) / 44) * rp.life;
            if (ring > rippleBoost) {
              rippleBoost = ring;
              rippleColor = toneRgb(rp.tone, isDark);
            }
          }

          const intensity = Math.min(1, energy * 0.85 + lensBand * 0.24 + rippleBoost * 0.95);

          // Keep ambient lattice quiet and legible under typography
          if (intensity < 0.08 && wave < 0.52) continue;

          let glyph: string;
          if (intensity > 0.22) {
            const gIdx = Math.min(
              GLYPHS_ACTIVE.length - 1,
              Math.floor(intensity * GLYPHS_ACTIVE.length)
            );
            glyph = GLYPHS_ACTIVE[gIdx];
          } else {
            const gIdx = Math.floor(seed * GLYPHS_IDLE.length);
            glyph = GLYPHS_IDLE[gIdx];
          }

          let rgb = baseInk;
          const mobileAtten = width < 640 ? (isDark ? 0.68 : 0.52) : 1;
          let alpha = (isDark ? 0.14 : 0.15) * wave * edgeMask * mobileAtten;

          if (rippleColor && rippleBoost > 0.12) {
            rgb = rippleColor;
            alpha = Math.min(0.88, (0.28 + rippleBoost * 0.65) * edgeMask * mobileAtten);
          } else if (lensBand > 0.35 && intensity > 0.16) {
            rgb = x > lensX + 10 ? accentInk : warmInk;
            alpha = Math.min(isDark ? 0.68 : 0.62, (0.18 + intensity * 0.52) * edgeMask * mobileAtten);
          } else if (energy > 0.12) {
            rgb = x > lensX ? accentInk : baseInk;
            alpha = Math.min(isDark ? 0.56 : 0.5, (0.14 + energy * 0.44) * edgeMask * mobileAtten);
          }

          if (alpha < 0.025) continue;
          ctx.fillStyle = `rgba(${rgb[0]},${rgb[1]},${rgb[2]},${alpha.toFixed(3)})`;
          ctx.fillText(glyph, x, y);
        }
      }

      // Draw crisp pixel/glyph heads for packets
      const packetMobileAtten = width < 640 ? (isDark ? 0.65 : 0.48) : 1;
      for (const p of packets) {
        const afterLens = p.x > lensX;
        const rgb = afterLens ? accentInk : warmInk;
        const alpha = (isDark ? 0.66 : 0.58) * p.energy * packetMobileAtten;
        ctx.fillStyle = `rgba(${rgb[0]},${rgb[1]},${rgb[2]},${alpha.toFixed(3)})`;
        ctx.fillText(PACKET_CHARS[p.kind], p.x, p.y);
      }

      ctx.restore();
    }

    function tick(now: number) {
      raf = 0;
      if (!visible || document.hidden || reduced) return;
      if (last && now - last < 32) {
        raf = requestAnimationFrame(tick);
        return;
      }
      const dt = Math.min(0.05, last ? (now - last) / 1000 : 1 / 30);
      last = now;
      drawFrame(dt);
      raf = requestAnimationFrame(tick);
    }

    function start() {
      if (!raf && visible && !document.hidden && !reduced) {
        last = 0;
        raf = requestAnimationFrame(tick);
      }
    }

    function stop() {
      if (raf) {
        cancelAnimationFrame(raf);
        raf = 0;
      }
    }

    function onPointerMove(e: PointerEvent) {
      if (!canvas) return;
      const rect = canvas.getBoundingClientRect();
      if (
        e.clientX >= rect.left &&
        e.clientX <= rect.right &&
        e.clientY >= rect.top &&
        e.clientY <= rect.bottom
      ) {
        pointer.x = e.clientX - rect.left;
        pointer.y = e.clientY - rect.top;
        pointer.active = e.pointerType !== 'touch';
      } else {
        pointer.active = false;
      }
    }

    function onPointerDown(e: PointerEvent) {
      if (!canvas) return;
      const rect = canvas.getBoundingClientRect();
      if (
        e.clientX >= rect.left &&
        e.clientX <= rect.right &&
        e.clientY >= rect.top &&
        e.clientY <= rect.bottom
      ) {
        const x = e.clientX - rect.left;
        const y = e.clientY - rect.top;
        ripplesRef.current.push({
          x,
          y,
          radius: 8,
          maxRadius: 280,
          life: 1,
          tone: x > width * 0.62 ? 'accent' : 'amber',
        });
        stampWake(x, y, 0.9, 3);
        if (reduced) drawFrame(0);
      }
    }

    function onVisibility() {
      if (document.hidden) stop();
      else start();
    }

    function onMotionChange() {
      reduced = motionQuery.matches;
      if (reduced) {
        stop();
        drawFrame(0);
      } else {
        start();
      }
    }

    const ro = new ResizeObserver(resize);
    ro.observe(canvas);

    const io = new IntersectionObserver((entries) => {
      visible = entries[0]?.isIntersecting ?? true;
      if (visible) start();
      else stop();
    });
    io.observe(canvas);

    window.addEventListener('pointermove', onPointerMove, { passive: true });
    window.addEventListener('pointerdown', onPointerDown, { passive: true });
    document.addEventListener('visibilitychange', onVisibility);
    motionQuery.addEventListener('change', onMotionChange);

    resize();
    // Warm up a few frames so the initial render already shows living trails
    for (let i = 0; i < 24; i++) stepPhysics(1 / 60);
    drawFrame(0);
    start();

    return () => {
      stop();
      ro.disconnect();
      io.disconnect();
      window.removeEventListener('pointermove', onPointerMove);
      window.removeEventListener('pointerdown', onPointerDown);
      document.removeEventListener('visibilitychange', onVisibility);
      motionQuery.removeEventListener('change', onMotionChange);
    };
  }, []);

  return (
    <canvas
      ref={canvasRef}
      aria-hidden="true"
      className={`pointer-events-none block h-full w-full ${className}`}
    />
  );
}

export default ActionLensGrid;
