import { useEffect, useRef } from 'react';

// Orthographic projection of three wireframe optical surfaces.
// Draw once per resize. Scroll moves the figure's compositor layer only.
export function LensDiagram() {
  const ref = useRef<HTMLCanvasElement>(null);
  useEffect(() => {
    const canvas = ref.current;
    const ctx = canvas?.getContext('2d');
    if (!canvas || !ctx) return;
    function draw() {
      if (!canvas || !ctx) return;
      const { width, height } = canvas.getBoundingClientRect();
      const dpr = Math.min(devicePixelRatio, 2);
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
      const scale = Math.min(width / 530, height / 310) * dpr;
      ctx.setTransform(scale, 0, 0, scale, canvas.width / 2, canvas.height / 2);
      ctx.rotate(-0.19);
      const tau = Math.PI * 2;
      function ellipse(x: number, radius: number, color: string, fill?: string) {
        if (!ctx) return;
        ctx.beginPath();
        ctx.ellipse(x, 0, radius * 0.34, radius, -0.05, 0, tau);
        if (fill) { ctx.fillStyle = fill; ctx.fill(); }
        ctx.strokeStyle = color;
        ctx.stroke();
      }
      ctx.lineWidth = 0.8;
      for (let beam = -4; beam <= 4; beam++) {
        ctx.beginPath();
        ctx.moveTo(-285, beam * 17);
        ctx.lineTo(-83, beam * 17);
        ctx.lineTo(73, beam * 5);
        ctx.lineTo(188, 0);
        ctx.lineTo(280, -beam * 4);
        ctx.strokeStyle = beam === 0 ? '#fff' : 'rgba(218,245,255,.59)';
        ctx.stroke();
      }
      for (const [x, r, depth] of [[-94, 92, 24], [-3, 117, 35], [89, 80, 19]]) {
        ellipse(x, r, '#c2ddff', 'rgba(12,47,110,.78)');
        for (let i = 0; i <= depth; i += 2) {
          const bulge = 1 + 0.055 * Math.sin(i / depth * Math.PI);
          ellipse(x + i, r * bulge, 'rgba(180,219,255,.44)');
        }
        ellipse(x + depth, r, '#f1fbff', 'rgba(103,178,248,.16)');
        for (let k = 1; k < 12; k++) {
          ellipse(x + depth + 1, r * k / 12, 'rgba(188,226,255,.39)');
        }
        for (let j = 0; j < 72; j++) {
          const a = j * tau / 72;
          const px = Math.cos(a) * r * .34 + Math.sin(a) * r * .05;
          const py = Math.sin(a) * r;
          ctx.beginPath();
          ctx.moveTo(x + px, py);
          ctx.lineTo(x + depth + px, py);
          ctx.strokeStyle = 'rgba(222,245,255,.55)';
          ctx.stroke();
        }
      }
    }
    const observer = new ResizeObserver(draw);
    observer.observe(canvas);
    draw();
    return () => observer.disconnect();
  }, []);
  return <canvas ref={ref} className="lens-diagram" aria-hidden="true" />;
}
