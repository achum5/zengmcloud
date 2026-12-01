import { describe, expect, test } from "vitest";
import { carried, KEEP_MS, KEPT_FILENAME, toFetch } from "./keepOldFiles.ts";

describe("keepOldFiles", () => {
	test("an open page's later parts are kept, not what it loaded as it opened", () => {
		for (const filename of [
			"ui-chunk-Cs9avkhv.js",
			"ui-mesh-DZrUlat-.js",
			"court-2026.12.01.1169.js",
			"court-mesh-CNOkDZdS.js",
			"heads-2026.12.01.1169.js",
			"light-094df83e8c.css",
			"names-605e7a8bcd.json",
		]) {
			expect(carried(filename)).toBe(true);
		}
		for (const filename of [
			"ui-2026.12.01.1169.js",
			"worker-2026.12.01.1169.js",
			"ui-chunk-Cs9avkhv.js.map",
			KEPT_FILENAME,
			"../index.html",
			"a/b.js",
		]) {
			expect(carried(filename)).toBe(false);
		}
	});

	test("old ones still in their time, newest first, none this build has", () => {
		const now = 1_000_000_000_000;
		const prev = {
			files: {
				"ui-chunk-old.js": now - KEEP_MS - 1,
				"ui-chunk-a.js": now - 60_000,
				"ui-chunk-b.js": now - 30_000,
				"ui-chunk-same.js": now - 10_000,
				"ui-2026.12.01.1169.js": now - 10_000,
				"../../etc/passwd.js": now,
			},
		};
		expect(
			toFetch(prev, new Set(["ui-chunk-same.js"]), now).map(([f]) => f),
		).toEqual(["ui-chunk-b.js", "ui-chunk-a.js"]);
	});
});
