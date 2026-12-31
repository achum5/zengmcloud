import fs from "node:fs";
import path from "node:path";
import { assert, test } from "vitest";

// NOBODY WRITES TO THE LEAGUE'S DATABASE BUT THE CACHE.
//
// The change tracker is the cache's: a row written past it stays on the device
// that wrote it, and a shared league's other devices never get it, with nothing
// in the log to say so (12-31: a renamed award, old voting filled in, filed
// recaps cleared). For a change to rows the cache doesn't hold, past seasons'
// and retired players', see changeRows.ts.
//
// These do it for a reason:
const ALLOWED: Record<string, string> = {
	"db/": "the cache itself, and upgrades of a league as it opens",
	"core/sync/": "a league mate's changes put away, and sync's own rows",
	"core/debug/": "typed into the console",
	"core/league/createStream.ts": "a league being made, in no room yet",
	"core/league/importBuffer.ts": "a league being made",
	"core/league/clone.ts": "a copy, into its own database",
	"core/collegeLevel/headToHead.ts": "a league file being opened",
	"core/season/getSeasonLeaders.ts":
		"kept figures, worked out alike everywhere",
	"api/index.ts": "Delete Old Data and upgrade65, not in a shared league",
};
const API_WRITES = 2;

const src = path.join(import.meta.dirname, "../src/worker");
const WRITE =
	/idb\.league\s*\.(?:put|add|delete|clear)\(|idb\.league\s*\.transaction\([^;]*?"readwrite"/g;

test("no write past the cache", () => {
	const found: string[] = [];
	for (const file of fs.readdirSync(src, { recursive: true }) as string[]) {
		if (!file.endsWith(".ts") || file.includes(".test.")) {
			continue;
		}
		const writes = [
			...fs.readFileSync(path.join(src, file), "utf8").matchAll(WRITE),
		].length;
		if (
			writes > (file === "api/index.ts" ? API_WRITES : 0) &&
			(file === "api/index.ts" ||
				!Object.keys(ALLOWED).some((allowed) => file.startsWith(allowed)))
		) {
			found.push(`${file}: ${writes}`);
		}
	}
	assert.deepEqual(found, []);
});
