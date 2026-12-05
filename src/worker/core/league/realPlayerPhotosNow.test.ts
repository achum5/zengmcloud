import { assert, beforeEach, describe, test, vi } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { DEFAULT_LEVEL, PLAYER } from "../../../common/constants.ts";
import player from "../player/index.ts";

vi.mock("../../util/toUI.ts", () => ({ toUI: async () => {} }));

const { applyRealPlayerPhotosNow, realPlayerPhotosListed } =
	await import("./realPlayerPhotosNow.ts");

// Global Settings' Player Photos put on an open league when League Settings'
// button is pressed: every player it lists, over what he had; the rest left
// alone.

const SEASON = 2024;

const setup = async (meta: Record<string, unknown>) => {
	resetG();
	const make = (tid: number, draftYear: number, srID: string | undefined) => {
		const p = player.generate(tid, 25, draftYear, true, DEFAULT_LEVEL);
		p.firstName = "Joe";
		p.lastName = `Smith${srID}`;
		if (srID !== undefined) {
			p.srID = srID;
		}
		return p;
	};
	const players = [
		make(0, SEASON - 3, "activ01"),
		make(PLAYER.RETIRED, 1990, "retir01"),
		make(PLAYER.UNDRAFTED, SEASON, "dp_2024_joe_smithprosp"),
		make(0, SEASON - 3, "other01"),
		make(0, SEASON - 3, undefined),
	].map((p, pid) => ({ ...p, pid }));
	// A photo he already had, from an older Player Photos.
	players[0]!.imgURL = "https://example.com/old.png";
	await resetCache({ players });
	idb.league = mockIDBLeague();
	idb.meta = {
		get: async (_store: string, key: string) => meta[key],
	} as any;
	return players;
};

const face = (players: { face: unknown }[]) =>
	structuredClone(players[1]!.face) as any;

describe("applyRealPlayerPhotosNow", () => {
	beforeEach(() => {
		resetG();
	});

	test("puts each listed photo or face on, over what was there", async () => {
		const players = await setup({});
		const newFace = face(players);
		newFace.body.color = "#123456";
		const photos = {
			activ01: "https://example.com/new.png",
			retir01: newFace,
			dp_2024_joe_smithprosp: "https://example.com/prospect.png",
		};
		idb.meta = {
			get: async (_store: string, key: string) =>
				key === "realPlayerPhotos" ? photos : undefined,
		} as any;

		assert.strictEqual(await realPlayerPhotosListed(), 3);
		const otherFace = structuredClone(players[3]!.face);

		assert.strictEqual(await applyRealPlayerPhotosNow(), 3);
		const after = await Promise.all(
			[0, 1, 2, 3].map((pid) => idb.cache.players.get(pid)),
		);
		assert.strictEqual(after[0]!.imgURL, "https://example.com/new.png");
		assert.strictEqual(after[1]!.imgURL, "");
		assert.strictEqual(after[1]!.face.body.color, "#123456");
		assert.strictEqual(after[2]!.imgURL, "https://example.com/prospect.png");
		assert.deepStrictEqual(after[3]!.face, otherFace);

		// Pressed again: nothing left to change.
		assert.strictEqual(await applyRealPlayerPhotosNow(), 0);
	});

	test("nothing without Player Photos", async () => {
		await setup({});
		assert.strictEqual(await realPlayerPhotosListed(), 0);
		assert.strictEqual(await applyRealPlayerPhotosNow(), 0);
	});
});
