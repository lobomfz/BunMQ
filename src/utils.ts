import type { BackoffOptions } from "./types";

export function calculateBackoff(attempt: number, options: BackoffOptions): number {
  if (options.type === "fixed") {
    return options.delay;
  }
  return options.delay * Math.pow(2, attempt - 1);
}
