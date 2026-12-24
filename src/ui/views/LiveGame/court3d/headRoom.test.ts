import type { FaceConfig } from "facesjs";
import { afterEach, assert, beforeEach, test, vi } from "vitest";

// (Each head kept on the device already: read back, none made.)
// (Each kept by what it was asked for as: a cast of one asked for small.)
const read: { small?: boolean }[] = [];
let kept = true;
vi.mock("./headStore.ts", () => ({
	headPlace: async (ask: object) => ({ ask }),
	storedCast: async () => ({
		pic: { w: 0, h: 0, data: new Uint8ClampedArray(0) },
		bump: { w: 0, h: 0, data: new Uint8Array(0) },
		meshes: [],
		reach: 1,
		cast: {
			points: new Int16Array(4),
			pic: new Uint8Array(4),
			reach: 1,
		},
	}),
	headKept: async () => true,
	castKept: async () => true,
	storedHead: async ({ ask }: { ask: { small?: boolean } }) => {
		read.push(ask);
		return kept ? { meshes: [] } : undefined;
	},
	storeHead: () => undefined,
	storeCast: () => undefined,
}));
let made = 0;
vi.mock("./headWorker.ts", () => ({
	buildHead: async () => {
		made += 1;
		return { meshes: [] };
	},
	headsDone: () => undefined,
}));
let held = false;
vi.mock("./detail.ts", async (original) => ({
	...(await original<typeof import("./detail.ts")>()),
	headsHeldNow: () => held,
}));

// (Not those another file's tests loaded, its store and all.)
vi.resetModules();
const { loadHeadDeep } = await import("./faces.ts");
const { holdSize, letGoHeld } = await import("./held.ts");

beforeEach(() => {
	vi.stubGlobal("matchMedia", () => ({ matches: true }));
});
afterEach(() => {
	vi.unstubAllGlobals();
});

const face = {} as FaceConfig;
const ask = (rank: number, far?: boolean) =>
	loadHeadDeep(face, undefined, false, false, true, true, rank, undefined, far);

test("on a phone out of room for close-up parts, the crew's heads come in without them; the men's as ever", async () => {
	assert.isNotOk((await ask(2))!.far);
	assert.isTrue((await ask(2, true))!.far);
	const full = {};
	holdSize("heads", full, 60 * 2 ** 20, full);
	assert.isTrue((await ask(2))!.far);
	assert.isNotOk((await ask(1))!.far);
	letGoHeld(full);
	assert.isNotOk((await ask(2))!.far);
});

test("a man's cast drawn till he is close: then the head it is of on a phone, one made whole on a computer", async () => {
	for (const near of ["small", "whole"] as const) {
		const light = (await loadHeadDeep(
			face,
			undefined,
			false,
			false,
			true,
			true,
			0,
			undefined,
			false,
			near,
		))!;
		assert.isDefined(light.cast);
		read.length = 0;
		const close = (await light.close!())!;
		assert.isUndefined(close.cast);
		assert.deepEqual(
			read.map((ask) => ask.small === true),
			[near === "small"],
		);
	}
});

test("while a phone builds a game, only the head of who the picture is about to be close on is made; the rest once it is built", async () => {
	const casts = await Promise.all(
		[0, 0].map((rank) =>
			loadHeadDeep(
				face,
				undefined,
				false,
				false,
				true,
				true,
				rank,
				undefined,
				false,
				"small",
			),
		),
	);
	const later = async () => {
		await new Promise((resolve) => {
			setTimeout(resolve, 50);
		});
		return made;
	};
	kept = false;
	held = true;
	made = 0;
	const near = casts[0]!.close!();
	assert.strictEqual(await later(), 0, "only near the lens");
	void casts[0]!.close!(true);
	assert.isDefined(await near);
	assert.strictEqual(made, 1);
	const other = casts[1]!.close!();
	assert.strictEqual(await later(), 1);
	held = false;
	assert.isDefined(await other);
	assert.strictEqual(made, 2);
});
