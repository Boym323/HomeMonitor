import assert from 'node:assert/strict';
import test from 'node:test';
import { graphHTTPError } from './graph-error.ts';

test('explains why retained rollups cannot be shown after raw samples expire', () => {
  assert.equal(
    graphHTTPError(503, 'raw samples unavailable to verify retained rollups\n').message,
    'Historické agregace nelze ověřit, protože zdrojové vzorky již nejsou dostupné.',
  );
});

test('keeps generic storage and other HTTP errors distinct', () => {
  assert.equal(graphHTTPError(503, 'storage unavailable').message, 'Úložiště metrik není dostupné.');
  assert.equal(graphHTTPError(502, 'storage query failed').message, 'Dotaz selhal (HTTP 502).');
});
