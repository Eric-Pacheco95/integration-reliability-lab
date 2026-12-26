// Shared by the real relay and the network-free browser simulator.
export const maxAttempts = 4;
export function decide(status, attempt, retryAfter = '', now = Date.now()) {
  if (!Number.isInteger(attempt) || attempt < 1 || attempt > maxAttempts)
    throw new RangeError('Invalid attempt.');
  if (status === 0 || (Number.isInteger(status) && status >= 100 && status <= 599)) {
    if (status >= 200 && status < 300) return {state:'delivered', delayMs:0};
    const temporary = [0,408,429].includes(status) || status >= 500;
    if (!temporary || attempt >= maxAttempts) return {state:'dead', delayMs:0};
    const floor = 1000 * 2 ** (attempt-1);
    const hint = String(retryAfter ?? '').trim();
    const wait = /^\d+$/.test(hint) ? Number(hint)*1000 : Date.parse(hint) - now;
    // Do not retry early when a provider requests a long cooling-off period.
    if (wait > 86_400_000) return {state:'dead', delayMs:0};
    return {state:'pending', delayMs: Math.max(floor, Number.isFinite(wait) ? wait : 0)};
  }
  throw new RangeError('Invalid HTTP status.');
}
