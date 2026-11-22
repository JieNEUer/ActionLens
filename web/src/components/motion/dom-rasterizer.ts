/**
 * Fast, viewport-scoped DOM-to-Canvas2D rasterizer for WebGL2 ParticleScroll.
 * Paints real DOM surfaces, borders, SVG icons, inner canvases, and exact
 * browser-laid-out typography (including wrapped CJK/Latin paragraphs and code
 * blocks) onto a transparent Canvas2D texture so the WebGL2 shaders dissolve
 * and condense actual page pixels rather than synthetic placeholders.
 */

function parseAlpha(color: string): number {
  if (!color || color === 'transparent') return 0;
  const slash = /\/\s*([\d.]+)(%?)\s*\)$/.exec(color);
  if (slash) return Number(slash[1]) / (slash[2] ? 100 : 1);
  const rgba = /^rgba\(([^)]+)\)$/.exec(color);
  if (rgba) return Number(rgba[1].split(',')[3] ?? 1);
  return 1;
}

function traceRoundedRect(
  ctx: CanvasRenderingContext2D,
  x: number,
  y: number,
  w: number,
  h: number,
  r: number,
) {
  const radius = Math.min(r, w * 0.5, h * 0.5);
  if (radius <= 0.5) {
    ctx.beginPath();
    ctx.rect(x, y, w, h);
    return;
  }
  ctx.beginPath();
  ctx.roundRect(x, y, w, h, radius);
}

function drawSvgElement(
  ctx: CanvasRenderingContext2D,
  svg: SVGSVGElement,
  rx: number,
  ry: number,
  rw: number,
  rh: number,
  style: CSSStyleDeclaration,
) {
  const vb = svg.viewBox?.baseVal;
  const vbW = vb && vb.width > 0 ? vb.width : 24;
  const vbH = vb && vb.height > 0 ? vb.height : 24;
  const vbX = vb ? vb.x : 0;
  const vbY = vb ? vb.y : 0;

  ctx.save();
  ctx.translate(rx, ry);
  ctx.scale(rw / vbW, rh / vbH);
  ctx.translate(-vbX, -vbY);

  const color = style.color || '#ffffff';
  const defaultStrokeWidth = Number(svg.getAttribute('stroke-width')) || 1.75;
  ctx.strokeStyle = color;
  ctx.fillStyle = color;
  ctx.lineWidth = defaultStrokeWidth;
  ctx.lineCap = 'round';
  ctx.lineJoin = 'round';

  const shapes = svg.querySelectorAll('path, circle, rect, line, polyline, polygon');
  for (let i = 0; i < shapes.length; i++) {
    const el = shapes[i];
    const tag = el.tagName.toLowerCase();
    const fillAttr = el.getAttribute('fill');
    const strokeAttr = el.getAttribute('stroke');
    const shouldFill = fillAttr && fillAttr !== 'none';
    const shouldStroke = strokeAttr !== 'none';

    if (tag === 'path') {
      const d = el.getAttribute('d');
      if (!d) continue;
      const p = new Path2D(d);
      if (shouldFill) ctx.fill(p);
      if (shouldStroke) ctx.stroke(p);
    } else if (tag === 'circle') {
      const cx = Number(el.getAttribute('cx') || 0);
      const cy = Number(el.getAttribute('cy') || 0);
      const r = Number(el.getAttribute('r') || 0);
      ctx.beginPath();
      ctx.arc(cx, cy, r, 0, Math.PI * 2);
      if (shouldFill) ctx.fill();
      if (shouldStroke) ctx.stroke();
    } else if (tag === 'rect') {
      const x = Number(el.getAttribute('x') || 0);
      const y = Number(el.getAttribute('y') || 0);
      const w = Number(el.getAttribute('width') || 0);
      const h = Number(el.getAttribute('height') || 0);
      const rad = Number(el.getAttribute('rx') || 0);
      traceRoundedRect(ctx, x, y, w, h, rad);
      if (shouldFill) ctx.fill();
      if (shouldStroke) ctx.stroke();
    } else if (tag === 'line') {
      ctx.beginPath();
      ctx.moveTo(Number(el.getAttribute('x1') || 0), Number(el.getAttribute('y1') || 0));
      ctx.lineTo(Number(el.getAttribute('x2') || 0), Number(el.getAttribute('y2') || 0));
      ctx.stroke();
    } else if (tag === 'polyline' || tag === 'polygon') {
      const pts = (el.getAttribute('points') || '')
        .trim()
        .split(/[\s,]+/)
        .map(Number);
      if (pts.length >= 4) {
        ctx.beginPath();
        ctx.moveTo(pts[0], pts[1]);
        for (let j = 2; j < pts.length - 1; j += 2) {
          ctx.lineTo(pts[j], pts[j + 1]);
        }
        if (tag === 'polygon') ctx.closePath();
        if (shouldFill) ctx.fill();
        if (shouldStroke) ctx.stroke();
      }
    }
  }

  ctx.restore();
}

function paintTextNode(
  ctx: CanvasRenderingContext2D,
  node: Text,
  style: CSSStyleDeclaration,
  originX: number,
  originY: number,
  minY: number,
  maxY: number,
  range: Range,
) {
  const raw = node.nodeValue;
  if (!raw || !raw.trim()) return;

  const whiteSpace = style.whiteSpace;
  const isPre =
    whiteSpace === 'pre' ||
    whiteSpace === 'pre-wrap' ||
    whiteSpace === 'break-spaces';

  range.selectNodeContents(node);
  const fullBox = range.getBoundingClientRect();
  if (
    fullBox.width <= 0 ||
    fullBox.height <= 0 ||
    fullBox.bottom - originY < minY ||
    fullBox.top - originY > maxY
  ) {
    return;
  }

  const fontStyle = style.fontStyle || 'normal';
  const fontWeight = style.fontWeight || '400';
  const fontSize = style.fontSize || '14px';
  const fontFamily = style.fontFamily || 'sans-serif';
  ctx.font = `${fontStyle} ${fontWeight} ${fontSize} ${fontFamily}`;
  ctx.fillStyle = style.color || '#ffffff';
  ctx.textAlign = 'left';
  ctx.textBaseline = 'middle';

  if (isPre) {
    let offset = 0;
    const lines = raw.split('\n');
    for (let i = 0; i < lines.length; i++) {
      const line = lines[i];
      const len = line.length;
      if (len > 0 && line.trim().length > 0) {
        range.setStart(node, offset);
        range.setEnd(node, offset + len);
        const rect = range.getBoundingClientRect();
        const top = rect.top - originY;
        const bottom = rect.bottom - originY;
        if (bottom >= minY && top <= maxY && rect.width > 0) {
          ctx.fillText(line, rect.left - originX, top + rect.height * 0.52);
        }
      }
      offset += len + 1;
    }
    return;
  }

  const clientRects = range.getClientRects();
  if (clientRects.length === 0) return;

  const collapsed = raw.replace(/\s+/g, ' ');
  if (clientRects.length === 1) {
    const r = clientRects[0];
    const top = r.top - originY;
    if (r.bottom - originY >= minY && top <= maxY) {
      ctx.fillText(collapsed.trim(), r.left - originX, top + r.height * 0.52);
    }
    return;
  }

  // Multi-line wrapped text: binary-search each visual line break using Range rects
  const totalLen = raw.length;
  let start = 0;
  while (start < totalLen && /\s/.test(raw[start])) start++;

  let guard = 0;
  while (start < totalLen && guard < 48) {
    guard++;
    range.setStart(node, start);
    range.setEnd(node, start + 1);
    const startRect = range.getBoundingClientRect();
    const lineTop = startRect.top;
    const lineMid = startRect.top + startRect.height * 0.5;

    let lo = start + 1;
    let hi = totalLen;
    let best = start + 1;

    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      range.setStart(node, start);
      range.setEnd(node, mid);
      const rects = range.getClientRects();
      let sameLine = true;
      for (let k = 0; k < rects.length; k++) {
        if (rects[k].width > 0 && Math.abs(rects[k].top + rects[k].height * 0.5 - lineMid) > startRect.height * 0.65) {
          sameLine = false;
          break;
        }
      }
      if (sameLine) {
        best = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }

    const segment = raw.slice(start, best).replace(/\s+/g, ' ').trim();
    if (segment) {
      range.setStart(node, start);
      range.setEnd(node, best);
      const segRect = range.getBoundingClientRect();
      const top = segRect.top - originY;
      if (segRect.bottom - originY >= minY && top <= maxY && segRect.width > 0) {
        ctx.fillText(segment, segRect.left - originX, top + segRect.height * 0.52);
      }
    }

    start = best;
    while (start < totalLen && /\s/.test(raw[start])) start++;
    if (lineTop - originY > maxY) break;
  }
}

export interface RasterizeViewportOptions {
  /** Only rasterize elements intersecting [minY, maxY] in viewport CSS pixels. */
  minY?: number;
  maxY?: number;
}

/**
 * Rasterizes the live DOM inside `content` into `source` (Canvas2D) with a
 * transparent backdrop (empty page margin stays alpha = 0).
 */
export function rasterizeViewportToCanvas(
  source: HTMLCanvasElement,
  ctx: CanvasRenderingContext2D,
  content: HTMLElement,
  dpr: number,
  options: RasterizeViewportOptions = {},
): void {
  const rootRect = content.getBoundingClientRect();
  const w = Math.max(rootRect.width, 1);
  const h = Math.max(rootRect.height, 1);
  const minY = Math.max(-24, (options.minY ?? 0) - 24);
  const maxY = Math.min(h + 24, (options.maxY ?? h) + 24);

  ctx.save();
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);

  const range = document.createRange();

  function walk(el: Element, inheritedAlpha: number, isRoot: boolean) {
    if (!isRoot && el.getAttribute('data-particle-ignore') === 'true') return;
    const style = getComputedStyle(el);
    if (style.display === 'none' || style.visibility === 'hidden') return;
    const ownOpacity = Number(style.opacity);
    const alpha = inheritedAlpha * (Number.isFinite(ownOpacity) ? ownOpacity : 1);
    if (alpha <= 0.01) return;

    const rect = el.getBoundingClientRect();
    const rx = rect.left - rootRect.left;
    const ry = rect.top - rootRect.top;
    const rw = rect.width;
    const rh = rect.height;

    if (!isRoot) {
      if (rw <= 0 || rh <= 0) return;
      if (ry + rh < minY || ry > maxY) return;
      if (rx + rw < -40 || rx > w + 40) return;
    }

    ctx.save();
    ctx.globalAlpha = alpha;

    const radius = parseFloat(style.borderTopLeftRadius) || 0;

    if (!isRoot) {
      // Paint box background (skip transparent backgrounds)
      const bgColor = style.backgroundColor;
      const bgAlpha = parseAlpha(bgColor);
      if (bgAlpha > 0.005) {
        traceRoundedRect(ctx, rx, ry, rw, rh, radius);
        ctx.fillStyle = bgColor;
        ctx.fill();
      }

      // Paint box border or subtle glass hairline ring
      const bw = parseFloat(style.borderTopWidth) || 0;
      const bc = style.borderTopColor;
      if (bw > 0 && parseAlpha(bc) > 0.005) {
        traceRoundedRect(ctx, rx + bw * 0.5, ry + bw * 0.5, Math.max(0, rw - bw), Math.max(0, rh - bw), radius);
        ctx.strokeStyle = bc;
        ctx.lineWidth = bw;
        ctx.stroke();
      } else if (
        el instanceof HTMLElement &&
        el.classList.contains('al-lens-surface')
      ) {
        traceRoundedRect(ctx, rx + 0.5, ry + 0.5, Math.max(0, rw - 1), Math.max(0, rh - 1), radius);
        const isDark = document.documentElement.classList.contains('dark');
        ctx.strokeStyle = isDark ? 'rgba(226,234,250,0.055)' : 'rgba(20,23,31,0.055)';
        ctx.lineWidth = 1;
        ctx.stroke();
      }
    }

    // Paint inner <canvas> elements (e.g. ActionLensGrid, PixelToggle)
    if (el instanceof HTMLCanvasElement) {
      if (el.width > 0 && el.height > 0 && el !== source) {
        try {
          ctx.drawImage(el, rx, ry, rw, rh);
        } catch {
          // Ignore tainted canvases
        }
      }
      ctx.restore();
      return;
    }

    // Paint inline <svg> icons
    if (el instanceof SVGSVGElement) {
      drawSvgElement(ctx, el, rx, ry, rw, rh, style);
      ctx.restore();
      return;
    }

    // Clip children if overflow is clipped
    const overflowX = style.overflowX;
    const overflowY = style.overflowY;
    const shouldClip =
      !isRoot &&
      (overflowX === 'hidden' ||
        overflowX === 'clip' ||
        overflowX === 'auto' ||
        overflowY === 'hidden' ||
        overflowY === 'clip' ||
        overflowY === 'auto');
    if (shouldClip) {
      traceRoundedRect(ctx, rx, ry, rw, rh, radius);
      ctx.clip();
    }

    // Walk child nodes in DOM paint order
    const children = el.childNodes;
    for (let i = 0; i < children.length; i++) {
      const child = children[i];
      if (child.nodeType === Node.TEXT_NODE) {
        paintTextNode(ctx, child as Text, style, rootRect.left, rootRect.top, minY, maxY, range);
      } else if (child.nodeType === Node.ELEMENT_NODE) {
        walk(child as Element, alpha, false);
      }
    }

    ctx.restore();
  }

  walk(content, 1, true);
  range.detach();
  ctx.restore();
}
