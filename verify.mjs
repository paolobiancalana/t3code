import assert from 'node:assert/strict';
import { integrationGateFixture } from './value.mjs';
const expected = process.env.GITHUB_EVENT_NAME === 'push' ? 1 : 2;
assert.equal(integrationGateFixture, expected);
