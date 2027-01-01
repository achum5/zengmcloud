import {
	afterAll,
	afterEach,
	assert,
	beforeAll,
	beforeEach,
	describe,
	test,
	vi,
} from "vitest";
import { compileStaged } from "./director.ts";
import { stepsRound } from "./evaluate.ts";
import { filmForTests } from "./film/forTests.ts";
import { setFilm } from "./film/load.ts";
import { setNets } from "./learned/load.ts";
import { netsForTests } from "./learned/forTests.ts";
import { partsOf, type Staged } from "./parts.ts";
import { bodyOf } from "./poses.ts";
import { cutComing, partsPutBy, putByFar } from "./putBy.ts";
import { packedForPage } from "./runs.ts";
import { momentAt } from "./scene.ts";
import { withSpots } from "./shotSpots.ts";
import { startsOf } from "./starts.ts";
import { withStarts } from "./startsKept.ts";
import { fakeGame, gidOf } from "./testGame.ts";
import { partsHearer } from "./partsHeard.ts";

// THE PARTS OF A GAME FAR FROM THE PLAY, PUT BY as it goes on, and there again
// before they are looked at: nothing of the game any different for it.

// (A worker's own: here, its bytes kept to hand.)
class Store {
	bytes: Uint8Array;
	constructor(of: Uint8Array[]) {
		this.bytes = of[0]!.slice();
	}
	slice(a: number, b: number) {
		return new Store([this.bytes.subarray(a, b)]);
	}
	arrayBuffer() {
		return Promise.resolve(this.bytes.slice().buffer);
	}
}
class Reader {
	static broken = false;
	readAsArrayBuffer(b: Store) {
		if (Reader.broken) {
			throw new Error("gone");
		}
		return b.bytes.slice().buffer;
	}
}
const SEED = "putBy";
const PARTS = 6;
const EVERY = 1000;

describe("3D: the parts of a game far from the play, put by", () => {
	let game: ReturnType<typeof fakeGame>;
	let parts: Staged[];
	let now = 0;
	beforeAll(async () => {
		await filmForTests();
		setNets(await netsForTests());
		game = fakeGame(SEED, 40);
		parts = partsOf(game.events)
			.slice(0, PARTS)
			.map((part) => {
				const tl = withSpots(
					compileStaged({
						...game,
						gid: gidOf(SEED),
						step: true,
						possession: true,
						learned: true,
						part,
						last: false,
					}),
				);
				const { value } = packedForPage(tl);
				withStarts(value, startsOf(tl));
				return value;
			});
	}, 240_000);
	beforeEach(() => {
		now = 1000;
		Reader.broken = false;
		vi.stubGlobal("Blob", Store);
		vi.stubGlobal("FileReaderSync", Reader);
		vi.spyOn(performance, "now").mockImplementation(() => now);
	});
	afterEach(() => {
		vi.restoreAllMocks();
		vi.unstubAllGlobals();
	});
	afterAll(() => {
		setFilm(undefined);
		setNets(undefined);
	});

	// A court told them, one after the other.
	const court = () => {
		let tl!: Staged;
		const hear = partsHearer((sofar) => {
			tl = sofar;
		});
		const said = structuredClone(parts);
		return {
			tl: () => tl,
			next: () => {
				const part = said.shift();
				if (part) {
					hear({
						t: "parts",
						again: !tl,
						staging: undefined,
						parts: [part],
						left: [],
					});
				}
			},
		};
	};
	const at = (tl: Staged, t: number) =>
		momentAt(tl, t, game.players, () => bodyOf(), { rate: 1, wall: t });
	// (So long of the game on, a frame's look at a time.)
	const goOn = async (tl: Staged, t: number) => {
		now += EVERY;
		putByFar(tl, t, stepsRound);
		await new Promise((resolve) => setTimeout(resolve, 0));
	};

	test("played through as its parts come in: the same game, next to nothing looked at that is put by", async () => {
		const his = court();
		vi.stubGlobal("FileReaderSync", undefined);
		const whole = court();
		for (let k = 0; k < PARTS; k++) {
			whole.next();
		}
		vi.stubGlobal("FileReaderSync", Reader);
		const all = whole.tl();
		assert.deepEqual(partsPutBy(all), [0, 0, 0]);

		assert.isTrue([...all.tracks.values()].every((tr) => !!tr.runs));
		let [most, looks, reads, had] = [0, 0, 0, 0];
		his.next();
		his.next();
		for (let t = 0; t < all.end; t += EVERY) {
			if ((t / EVERY) % 5 === 4) {
				his.next();
			}
			const tl = his.tl();
			await goOn(tl, t);
			const [, away, read] = partsPutBy(tl);
			most = Math.max(most, away);
			if (read > had) {
				reads += 1;
				had = read;
			}
			if (t % (EVERY * 7) === 0 && t < tl.end) {
				looks += 1;
				assert.deepEqual(at(tl, t), at(all, t), `at ${t}`);
			}
		}
		assert.isAtLeast(most, PARTS - 3);
		// (But for a man stood as he was minutes ago: how everybody was then.)
		assert.isAtMost(reads, looks / 100);
	}, 120_000);

	test("cut across the game: there the moment it is looked at, or ahead of it if it is known", async () => {
		const [whole, his] = [court(), court()];
		for (let k = 0; k < PARTS; k++) {
			whole.next();
			his.next();
		}
		const tl = his.tl();
		const midway = (k: number) => (parts[k]!.from! + parts[k + 1]!.from!) / 2;
		const far = midway(PARTS - 2);
		const further = midway(PARTS - 3);
		for (let t = 0; t < 15_000; t += EVERY) {
			await goOn(tl, 5000);
		}
		const [, away] = partsPutBy(tl);
		assert.isAtLeast(away, 2);
		assert.deepEqual(at(tl, far), at(whole.tl(), far));
		const [, , read] = partsPutBy(tl);
		assert.isAbove(read, 0);

		for (let t = 0; t < 15_000; t += EVERY) {
			await goOn(tl, 5000);
		}
		cutComing(tl, further);
		await goOn(tl, 5000);
		assert.deepEqual(at(tl, further), at(whole.tl(), further));
		assert.strictEqual(partsPutBy(tl)[2], read);
	}, 120_000);
});
