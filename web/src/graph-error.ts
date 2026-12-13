const UNVERIFIABLE_ROLLUP_ERROR = 'raw samples unavailable to verify retained rollups';

export function graphHTTPError(status: number, body: string): Error {
  if (status === 503 && body.includes(UNVERIFIABLE_ROLLUP_ERROR)) {
    return new Error('Historické agregace nelze ověřit, protože zdrojové vzorky již nejsou dostupné.');
  }
  if (status === 503) return new Error('Úložiště metrik není dostupné.');
  return new Error(`Dotaz selhal (HTTP ${status}).`);
}
