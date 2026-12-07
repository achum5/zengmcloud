import { assert, beforeEach, describe, test, vi } from "vitest";
import { idb } from "../../db/index.ts";

const { refreshRealTeamInfo, parseRealTeamInfo } =
	await import("./realTeamInfoFile.ts");

// Global Settings' Team Info kept up to date with the link it was loaded
// from (Alex 12-07: a new college league wore plain uniforms because the copy
// saved the day before had none).

const URL = "https://example.com/team-info.json";

const fileWith = (jerseys: boolean) => ({
	ATL: { region: "Atlanta", name: "Hawks", abbrev: "ATL" },
	college: {
		schools: {
			DUR: {
				region: "Duke",
				...(jerseys
					? {
							jerseySkins: {
								home: "https://example.com/DUR-home.png",
								away: "https://example.com/DUR-away.png",
							},
						}
					: {}),
			},
		},
	},
});

let meta: Record<string, unknown>;
let served: unknown;
let fetches = 0;

const setup = (stored: Record<string, unknown>) => {
	meta = { ...stored };
	idb.meta = {
		get: async (_store: string, key: string) => meta[key],
		put: async (_store: string, value: unknown, key: string) => {
			meta[key] = value;
		},
		transaction: async () => ({
			store: {
				put: async (value: unknown, key: string) => {
					meta[key] = value;
				},
			},
		}),
	} as any;
};

beforeEach(() => {
	fetches = 0;
	vi.stubGlobal("fetch", async (url: string) => {
		fetches += 1;
		assert.strictEqual(url, URL);
		return new Response(JSON.stringify(served), { status: 200 });
	});
});

const old = parseRealTeamInfo(fileWith(false));

describe("refreshRealTeamInfo", () => {
	test("a copy loaded from the link gets what the link has now", async () => {
		setup({ ...old, realTeamInfoLink: { url: URL } });
		served = fileWith(true);
		assert.isTrue(await refreshRealTeamInfo({ now: true }));
		assert.deepStrictEqual(
			(meta.realSchoolInfo as any).schools.DUR.jerseySkins.home,
			"https://example.com/DUR-home.png",
		);
		assert.strictEqual((meta.realTeamInfo as any).ATL.name, "Hawks");
		// Unchanged since: nothing saved again.
		assert.isFalse(await refreshRealTeamInfo({ now: true }));
		assert.strictEqual(fetches, 2);
	});

	test("one saved before the link was kept uses the box's link", async () => {
		setup({ ...old });
		served = fileWith(true);
		assert.isTrue(await refreshRealTeamInfo({ fallbackURL: URL, now: true }));
		assert.deepStrictEqual((meta.realTeamInfoLink as any).url, URL);
		assert.isDefined((meta.realSchoolInfo as any).schools.DUR.jerseySkins);
	});

	test("edited by hand, or nothing saved: left alone", async () => {
		setup({ ...old, realTeamInfoLink: null });
		served = fileWith(true);
		assert.isFalse(await refreshRealTeamInfo({ fallbackURL: URL, now: true }));
		assert.isUndefined((meta.realSchoolInfo as any).schools.DUR.jerseySkins);
		setup({});
		assert.isFalse(await refreshRealTeamInfo({ fallbackURL: URL, now: true }));
		assert.strictEqual(fetches, 0);
	});

	test("a file that doesn't check out keeps the saved copy", async () => {
		setup({ ...old, realTeamInfoLink: { url: URL } });
		served = { college: { schools: "nope" } };
		assert.isFalse(await refreshRealTeamInfo({ now: true }));
		assert.isUndefined((meta.realSchoolInfo as any).schools.DUR.jerseySkins);
	});
});
