// Parameters are minute cutoff, sender and hour cutoff.
export const rateExceeded = `
  SELECT COALESCE(SUM(created_at > ?), 0) >= 5 OR COUNT(*) >= 30
  FROM rate_limits
  WHERE sender = ? AND created_at > ?
`;

export function rateWindow(now: number): [number, number] {
  return [now - 60_000, now - 3_600_000];
}
