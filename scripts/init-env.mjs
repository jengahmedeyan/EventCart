// Creates infra/.env from infra/.env.example, filling every empty *_PASSWORD with a random value.
// Never overwrites an existing infra/.env (your databases were initialised with those passwords).
import { randomBytes } from 'node:crypto';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';

const examplePath = new URL('../infra/.env.example', import.meta.url);
const envPath = new URL('../infra/.env', import.meta.url);

if (existsSync(envPath)) {
  console.log('infra/.env already exists, leaving it unchanged.');
  console.log('To start over: pnpm infra:reset, delete infra/.env, then run this again.');
  process.exit(0);
}

let generated = 0;
const lines = readFileSync(examplePath, 'utf8')
  .split(/\r?\n/)
  .map((line) => {
    const match = /^([A-Z0-9_]+_PASSWORD)=$/.exec(line);
    if (!match) return line;
    generated += 1;
    // base64url: no characters that need quoting in URLs or shells.
    return `${match[1]}=${randomBytes(24).toString('base64url')}`;
  });

writeFileSync(envPath, lines.join('\n'), { mode: 0o600 });
console.log(`Created infra/.env with ${generated} generated passwords.`);
