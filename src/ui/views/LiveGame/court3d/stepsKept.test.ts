import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { crewFor } from "./crew.ts";
import { compileStaged } from "./director.ts";
import { fromCut, inOnePicture, stepsUnkept } from "./evaluate.ts";
import { filmForTests } from "./film/forTests.ts";
import { setFilm } from "./film/load.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { mergeCourt, partsOf, type Staged } from "./parts.ts";
import { bodyOf } from "./poses.ts";
import { cutAhead, momentAt } from "./scene.ts";
import { startsOf, withStarts } from "./starts.ts";
import { withSpots } from "./shotSpots.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// EVERY MAN'S STEPS ARE PLANNED AS THE GAME IS STAGED, and come with it (see
// evaluate.ts's keptSteps). Planned again with the picture on - a minute and
// more of them at a time - they were its longest stops of all.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const SEED = "stepsKept";

describe("3D: a man's steps, kept with the game", () => {
	let players: ReturnType<typeof fakeGame>["players"];
	let staged: { tl: Staged; starts: ReturnType<typeof startsOf> }[];
	beforeAll(async () => {
		await filmForTests();
		const { readFileSync } = await importNode("node:fs");
		const buf: Uint8Array = readFileSync("public/img/possessions/engine.bin");
		setNets(
			parseNets(
				buf.buffer.slice(
					buf.byteOffset,
					buf.byteOffset + buf.byteLength,
				) as ArrayBuffer,
			),
		);
		const game = fakeGame(SEED, 40);
		// (Rated, as the possession sim's men are: each his own way of going.)
		game.players = game.players.map((p, i) => ({
			...p,
			ratings: {
				hgt: 20 + 13 * (i % 6),
				spd: 50 + 7 * (i % 5),
				jmp: 45 + 5 * (i % 7),
				stre: 40 + 6 * (i % 6),
				diq: 45 + 8 * (i % 4),
				oiq: 45 + 6 * (i % 5),
			},
		}));
		players = game.players;
		const parts = partsOf(game.events);
		staged = parts.slice(0, 5).map((part) => {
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
			return { tl, starts: startsOf(tl) };
		});
	}, 120_000);
	afterAll(() => {
		setFilm(undefined);
		setNets(undefined);
	});

	const joined = (steps: boolean): Staged => {
		const all = staged.map(({ tl, starts }) => {
			const part: Staged = { ...tl, keptSteps: undefined };
			if (steps) {
				withStarts(part, starts);
			}
			return part;
		});
		const tl = all.reduce(mergeCourt);
		if (!steps) {
			tl.keptSteps = undefined;
		}
		return tl;
	};
	// (Not the breaks between periods, no time in the game as shown.)
	const inPlay = (tl: Staged) => (x: { t0: number; t1: number }) =>
		!tl.gaps?.some(([a, b]) => x.t0 >= a && x.t1 <= b);

	test("they are found again once its parts are joined", () => {
		const tl = joined(true);
		// (Men going off and coming on in it.)
		const offs = [...tl.tracks.values()].flatMap((tr) =>
			tr.shown.filter(([t, on]) => !on && t > 0),
		);
		assert.isAbove(offs.length, 0);
		assert.isAbove(stepsUnkept(joined(false)).length, 50);
		assert.deepEqual(stepsUnkept(tl).filter(inPlay(tl)), []);
	});

	// How much is worked out by it and kept: everything that is, is put in a
	// map.
	const putBy = (f: () => void): number => {
		const { set } = Map.prototype;
		let n = 0;
		// oxlint-disable-next-line no-extend-native
		Map.prototype.set = function (k, v) {
			n += 1;
			return set.call(this, k, v);
		};
		try {
			f();
		} finally {
			// oxlint-disable-next-line no-extend-native
			Map.prototype.set = set;
		}
		return n;
	};

	// (With none kept, as when a game is on before they are in.)
	test("the next play made ready leaves this one's alone", () => {
		const body = bodyOf();
		const bodyFor = () => body;
		const crew = crewFor(gidOf(SEED), undefined, undefined);
		// A second and a half of a play, the next one - in the same long stretch
		// of a man's - made ready through the last second of it, or not.
		const played = (ready: boolean): number => {
			const tl = joined(false);
			const long = stepsUnkept(tl)
				.filter(inPlay(tl))
				.reduce((a, b) => (b.t1 - b.t0 > a.t1 - a.t0 ? b : a));
			const from = long.t0 + (long.t1 - long.t0) * 0.5;
			const next = long.t0 + (long.t1 - long.t0) * 0.9;
			assert.isAbove(next - from, 6000);
			const pieces = cutAhead(tl, next, players, bodyFor, crew);
			for (const piece of cutAhead(tl, from, players, bodyFor, crew)) {
				inOnePicture(() => fromCut(piece));
			}
			const share = Math.ceil(pieces.length / 30);
			let put = 0;
			for (let i = 0; i < 60; i++) {
				const t = from + i * 25;
				const n = putBy(() => {
					momentAt(tl, t, players, bodyFor, { rate: 1, wall: t }, i < 3);
				});
				if (i < 20) {
					continue;
				}
				put += n;
				if (ready) {
					for (const piece of pieces.splice(0, share)) {
						inOnePicture(() => fromCut(piece));
					}
				}
			}
			return put;
		};
		const alone = played(false);
		const beside = played(true);
		assert.isBelow(beside / alone, 1.5);
	});

	// (Each done between two frames: one that is a tenth of it all is a frame
	// lost by itself.)
	test("nothing made ready for a cut is much of it by itself", () => {
		const body = bodyOf();
		const bodyFor = () => body;
		const crew = crewFor(gidOf(SEED), undefined, undefined);
		const tl = joined(true);
		const cuts = 8;
		let most = 0;
		for (let i = 1; i <= cuts; i++) {
			const t = (tl.end * i) / (cuts + 1);
			const each = cutAhead(tl, t, players, bodyFor, crew).map((piece) =>
				putBy(() => {
					inOnePicture(() => fromCut(piece));
				}),
			);
			most += Math.max(...each) / each.reduce((a, b) => a + b, 0);
		}
		assert.isBelow(most / cuts, 0.08);
	});
});
