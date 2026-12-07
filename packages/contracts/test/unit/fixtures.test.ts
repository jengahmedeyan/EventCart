import { readdirSync, readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { MESSAGE_DEFINITIONS, parseMessage } from '../../src/index.js';

/**
 * fixtures/ holds one example of every message version EVER published. Fixtures are never edited
 * or deleted while the version can still exist in a topic. If a schema change makes an old
 * fixture fail, the change is not backward compatible: add a new version instead.
 */
const fixturesDir = new URL('../../fixtures/', import.meta.url);
const fixtureFiles = readdirSync(fixturesDir).filter((name) => name.endsWith('.json'));

describe('historical fixtures', () => {
  it.each(fixtureFiles)('%s still parses with the current schemas', (file) => {
    const result = parseMessage(readFileSync(new URL(file, fixturesDir), 'utf8'));
    if (!result.ok) throw new Error(`${file}: ${result.reason}\n${result.detail}`);

    expect(`${result.message.type}.v${result.message.version}.json`).toBe(file);
  });

  it('every message definition has a fixture', () => {
    const expected = MESSAGE_DEFINITIONS.map((definition) => `${definition.type}.v${definition.version}.json`);
    const missing = expected.filter((file) => !fixtureFiles.includes(file));
    expect(missing).toEqual([]);
  });
});
