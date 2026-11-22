import type { MotionOptions, MotionController } from './motion-runtime';

export type PixelToggleOptions = MotionOptions & {
  checked?: boolean;
  sound?: boolean;
  transparent?: boolean;
  switchScale?: number;
  ariaLabel?: string;
  onCheckedChange?: (checked: boolean) => void;
};

export function mountPixelToggle(
  target: HTMLElement,
  options?: PixelToggleOptions
): Omit<MotionController, 'update'> & { update(options: PixelToggleOptions): void };
