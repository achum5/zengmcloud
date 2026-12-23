import { afterAll, assert, beforeAll, describe, test, vi } from "vitest";
import {
	compileStaged,
	type HandOn,
	type StageInput,
	stopGoing,
} from "./director.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { evalPlayer, whereIs } from "./evaluate.ts";
import { switchedAt, withBaskets } from "./geometry.ts";
import {
	joinsLive,
	mergeCourt,
	partsOf,
	startsPeriod,
	type CourtPart,
	type Staged,
} from "./parts.ts";
import { withSpots } from "./shotSpots.ts";
import { CLIP_LEAD_IN } from "./stageCourt.ts";
import { type Starts, startsBy, startsOf, withStarts } from "./starts.ts";
import { packedForPage, runsKept, runsPacked } from "./runs.ts";
import { momentAt } from "./scene.ts";
import { bodyOf, MESH_BUILD } from "./poses.ts";
import { fakeGame, gidOf } from "./testGame.ts";
import { pickShotSpots, withShotsAt } from "../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../worker/core/GameSim.basketball/realGameForTests.ts";

// THE SAME GAME ON EVERY DEVICE (see sameMath.ts, parts.ts, follow.ts): a
// part of a game, staged, is the very same - to the bit - wherever and
// whenever it is staged. Whatever this device staged before it (another
// game, the parts before it or after it, or nothing at all: a clip), and
// staged in nothing but sums that come out the same in every browser: not
// the device's clock, not its dice, not the browser's own sines and powers.

const importNode = (name: string) => import(/* @vite-ignore */ name);
let readFileSync: (file: URL | string, as?: "utf8") => any;
beforeAll(async () => {
	({ readFileSync } = await importNode("node:fs"));
});
const here = new URL(".", import.meta.url);

// What staging runs: the court worker's (src/court) - each part, then each
// man's strides through it - and the page's putting the parts together.
const STAGING = [
	"director.ts",
	"shotSpots.ts",
	"learned/load.ts",
	"parts.ts",
	"starts.ts",
];
// (Not staging, though staging's files bring them in: the lab's movement,
// in tests only - see director.ts's `moves` - and the word a staging worker
// sends that it is still at it, which changes nothing staged.)
const NOT_STAGING = [/\/moves\//, /\/stagingTick\.ts$/];
// Allowed, and why: the clock that says how much of the ball's facing is
// worked out ahead in a frame (evaluate.ts's warmFaces), never what it is;
// the dice a game's seeded ones stand in for (courtRng.ts), never thrown
// while a game is staged (the test after this one).
const ALLOWED: [RegExp, RegExp][] = [
	[/\/evaluate\.ts$/, /performance\.now\(\)/],
	[/\/courtRng\.ts$/, /Math\.random\(\)/],
	// (The one place a power is asked for: the shared one while staging.)
	[/\/sameMath\.ts$/, /depth > 0 \? samePow\(x, y\) : Math\.pow\(x, y\)/],
];
// The browser's own in each, not the shared math's. (Math.pow with them: the
// build writes it as **, and nothing stands in for that - see sameMath.ts's
// pow.)
const NOT_SHARED =
	/\bMath\.(?:pow|cbrt|sinh|cosh|log10|log1p|atanh|asinh|acosh|random)\b|\bDate\.now\b|\bperformance\.now\b|\bnew Date\b/;

const stagingFiles = () => {
	const seen = new Set<string>();
	const todo = STAGING.map((f) => new URL(f, here).href);
	while (todo.length > 0) {
		const file = todo.pop()!;
		if (seen.has(file) || NOT_STAGING.some((r) => r.test(file))) {
			continue;
		}
		seen.add(file);
		const src: string = readFileSync(new URL(file), "utf8");
		for (const m of src.matchAll(
			/(?:^|\n)(?:import|export)(?!\s+type\s)[^;]*?\sfrom\s+"(\.[^"]+\.tsx?)"|import\(\s*"(\.[^"]+\.tsx?)"\s*\)/g,
		)) {
			todo.push(new URL((m[1] ?? m[2])!, file).href);
		}
	}
	return [...seen];
};
const code = (src: string) =>
	src
		.replace(/\/\*[\S\s]*?\*\//g, (c) => c.replace(/[^\n]/g, " "))
		.replace(/(^|[^"':\\`])\/\/.*$/gm, "$1");

// A game the real sim played (the same every time), played once for the
// tests below.
let played: ReturnType<typeof simRealGame> | undefined;
const realGame = () => (played ??= simRealGame(11));
// The parts each period starts with (see partsOf: the opening period in
// two).
const periodStarts = (
	events: Parameters<typeof partsOf>[0],
	parts: CourtPart[],
): number[] =>
	parts.flatMap((p, i) => (i === 0 || startsPeriod(events, p.from) ? [i] : []));

describe("3D: the same game staged on every device", () => {
	test("staged in the shared math alone: no clock, no dice, no powers of the browser's own", () => {
		const files = stagingFiles();
		assert.isAbove(files.length, 30);
		const found: string[] = [];
		for (const file of files) {
			const where = file.slice(here.href.length);
			code(readFileSync(new URL(file), "utf8"))
				.split("\n")
				.forEach((line, i) => {
					const at = `${where}:${i + 1}: ${line.trim()}`;
					// (A power other than a square, or two to a whole number: the
					// browser's own - through sameMath.ts's pow instead, the
					// shared one while staging.)
					for (const [, base, exp] of line.matchAll(
						/([\w!).\]]+)\s*\*\*\s*(\(?[\w.-]+)/g,
					)) {
						if (exp !== "2" && !(base === "2" && !exp!.includes("."))) {
							found.push(at);
						}
					}
					if (
						NOT_SHARED.test(line) &&
						!ALLOWED.some(([f, l]) => f.test(file) && l.test(line))
					) {
						found.push(at);
					}
				});
		}
		assert.deepEqual(found, []);
	});

	// (The learned engine's weights in, as the game has them.)
	beforeAll(() => {
		const buf: Uint8Array = readFileSync("public/img/possessions/engine.bin");
		setNets(
			parseNets(
				buf.buffer.slice(
					buf.byteOffset,
					buf.byteOffset + buf.byteLength,
				) as ArrayBuffer,
			),
		);
	});
	afterAll(() => {
		setNets(undefined);
	});

	// A part staged as the court worker stages it - then each man's strides
	// through it, as it does next - with every sum of the device's own that
	// staging might reach for counted.
	const OWN = [
		"random",
		"cbrt",
		"sinh",
		"cosh",
		"log10",
		"log1p",
		"atanh",
		"asinh",
		"acosh",
	] as const;
	const stage = (input: StageInput, own: Map<string, number>) => {
		const was = new Map<string, unknown>();
		const count = (name: string, f: (...a: any[]) => any) =>
			function (this: unknown, ...a: any[]) {
				own.set(name, (own.get(name) ?? 0) + 1);
				return f.apply(this, a);
			};
		for (const name of OWN) {
			was.set(name, Math[name]);
			(Math as any)[name] = count(`Math.${name}`, Math[name]);
		}
		const now = performance.now;
		const dateNow = Date.now;
		performance.now = count("performance.now", now.bind(performance));
		Date.now = count("Date.now", dateNow);
		try {
			const tl = withSpots(compileStaged(input));
			startsOf(tl);
			return tl;
		} finally {
			for (const [name, f] of was) {
				(Math as any)[name] = f;
			}
			performance.now = now;
			Date.now = dateNow;
		}
	};

	// Another browser: its own sines, logs, powers and the rest each a bit
	// or two off node's.
	const anotherBrowser = () => {
		const was = new Map<string, unknown>();
		for (const name of [
			"sin",
			"cos",
			"tan",
			"atan",
			"atan2",
			"asin",
			"acos",
			"exp",
			"expm1",
			"tanh",
			"log",
			"log2",
			"pow",
			"hypot",
			...OWN.slice(1),
		] as const) {
			const f = Math[name] as (...a: number[]) => number;
			was.set(name, f);
			(Math as any)[name] = (...a: number[]) => f(...a) * (1 + 2 ** -50);
		}
		return () => {
			for (const [name, f] of was) {
				(Math as any)[name] = f;
			}
		};
	};

	// Where the two first part ways, number by number to the bit (Maps in
	// their own order).
	const firstDiff = (a: unknown, b: unknown, at = ""): string | undefined => {
		if (typeof a === "number" && typeof b === "number") {
			return Object.is(a, b) ? undefined : `${at}: ${a} vs ${b}`;
		}
		if (typeof a !== "object" || a === null || b === null) {
			return a === b ? undefined : `${at}: ${String(a)} vs ${String(b)}`;
		}
		if (typeof b !== "object" || Array.isArray(a) !== Array.isArray(b)) {
			return `${at}: not alike`;
		}
		if (a instanceof Map) {
			if (!(b instanceof Map) || a.size !== b.size) {
				return `${at}: not alike`;
			}
			const bk = [...b.keys()];
			let i = 0;
			for (const [k, v] of a) {
				if (!Object.is(k, bk[i++])) {
					return `${at}: keys ${String(k)} vs ${String(bk[i - 1])}`;
				}
				const d = firstDiff(v, b.get(k), `${at}.get(${String(k)})`);
				if (d) {
					return d;
				}
			}
			return undefined;
		}
		const ka = Object.keys(a);
		const kb = Object.keys(b);
		if (ka.join() !== kb.join()) {
			return `${at}: fields ${ka.join()} vs ${kb.join()}`;
		}
		for (const k of ka) {
			const d = firstDiff((a as any)[k], (b as any)[k], `${at}.${k}`);
			if (d) {
				return d;
			}
		}
		return undefined;
	};

	test.each([
		{ possession: false, what: "the plays" },
		{ possession: true, what: "the possession sim" },
	])(
		"a part is the same part whatever was staged before it ($what)",
		({ possession }) => {
			const switches = { step: true, possession, learned: true };
			const seed = `same-${possession}`;
			// (Each with ratings: the possession sim's men each step their own
			// way - see possession/gait.ts.)
			const rated = (g: ReturnType<typeof fakeGame>) => ({
				...g,
				players: g.players.map((p, i) => ({
					...p,
					ratings: {
						hgt: 20 + 13 * (i % 6),
						spd: 50 + 7 * (i % 5),
						jmp: 45 + 5 * (i % 7),
						stre: 40 + 6 * (i % 6),
						diq: 45 + 8 * (i % 4),
						oiq: 45 + 6 * (i % 5),
					},
				})),
			});
			const game = {
				...rated(fakeGame(seed, 50)),
				gid: gidOf(seed),
				...switches,
			};
			const other = {
				...rated(fakeGame("same-other", 15)),
				gid: 9,
				...switches,
			};
			const parts = partsOf(game.events);
			// (The second period's: one cut between two free throws - the
			// opening period's second part - the test after next.)
			const k = periodStarts(game.events, parts)[1]!;
			assert.isAtLeast(parts.length, k + 2);
			const end = parts.at(-1)!.to;
			const part = (i: number) => ({
				part: parts[i]!,
				last: parts[i]!.to === end,
			});
			const own = new Map<string, number>();
			// A clip: the second period's part, nothing staged before it - its
			// director begun from the tip, gone through the lines before it.
			stopGoing();
			const alone = stage({ ...game, ...part(k) }, own);
			// Another game, then the parts either side.
			for (const p of partsOf(other.events)) {
				stage({ ...other, part: p, last: false }, own);
			}
			let first: Staged | undefined;
			for (let i = 0; i < k; i++) {
				const s = stage({ ...game, ...part(i) }, own);
				first = first ? mergeCourt(first, s) : s;
			}
			// (Staged on from the part before it: the director that staged
			// that one going on - see the director's SAVE POINTS.)
			const on = stage({ ...game, ...part(k) }, own);
			stage({ ...game, ...part(k + 1) }, own);
			const after = stage({ ...game, ...part(k) }, own);
			assert.strictEqual(firstDiff(alone, on), undefined);
			assert.isAbove(alone.beats.length, 10);
			// (Each man's strides through it with it - see starts.ts - and,
			// the possession sim's, his steps.)
			assert.isTrue(
				[...alone.tracks.values()].some((tr) =>
					tr.moves.some((mv) => (mv.strides ?? mv.legs) !== undefined),
				),
			);
			assert.strictEqual((alone.keptSteps?.[0]?.size ?? 0) > 0, possession);
			assert.strictEqual(firstDiff(alone, after), undefined);
			assert.deepEqual(Object.fromEntries(own), {});
			// And played: a moment on from where it takes over, the part on its
			// own - a clip of it - is the game played on into it (see
			// evaluate.ts's tookOver): every man where he is, to within a
			// hundredth of a foot, and turned the same way.
			const into = mergeCourt(first!, after);
			const at = alone.from!;
			let far = 0;
			let round = 0;
			for (let t = at + 1200; t < at + 12_000; t += 100) {
				for (const pid of alone.tracks.keys()) {
					// (Shown with the baskets as they are then - see
					// geometry.ts.)
					const a = withBaskets(switchedAt(alone, t), () =>
						evalPlayer(alone, pid, t),
					);
					const b = withBaskets(switchedAt(into, t), () =>
						evalPlayer(into, pid, t),
					);
					if (a.shown) {
						far = Math.max(far, Math.hypot(a.x - b.x, a.y - b.y));
						round = Math.max(
							round,
							Math.abs(
								Math.atan2(Math.sin(a.yaw - b.yaw), Math.cos(a.yaw - b.yaw)),
							),
						);
					}
				}
			}
			assert.isBelow(far, 0.01);
			assert.isBelow(round, 0.01);
		},
		240_000,
	);

	// HANDED ON (see director.ts): a builder with no director of its own - a
	// fresh worker, everything it loaded begun afresh too - given the one
	// the last piece's builder handed on, goes on from where that one left
	// off: each piece the very piece the one director staging them all, one
	// after another, staged. Never the lines before it gone through again.
	test.each([
		{ possession: false, what: "the plays" },
		{ possession: true, what: "the possession sim" },
	])(
		"a piece staged from the director handed on is the same piece ($what)",
		async ({ possession }) => {
			const seed = `handed-${possession}`;
			const base = fakeGame(seed, 60);
			const game = {
				...base,
				players: base.players.map((p, i) => ({
					...p,
					ratings: {
						hgt: 20 + 13 * (i % 6),
						spd: 50 + 7 * (i % 5),
						jmp: 45 + 5 * (i % 7),
						stre: 40 + 6 * (i % 6),
						diq: 45 + 8 * (i % 4),
						oiq: 45 + 6 * (i % 5),
					},
				})),
				gid: gidOf(seed),
				step: true,
				possession,
				learned: true,
			};
			const parts = partsOf(game.events);
			assert.isAtLeast(parts.length, 4);
			const end = parts.at(-1)!.to;
			const asked = (k: number, more: Partial<StageInput>): StageInput => ({
				...game,
				part: parts[k]!,
				last: parts[k]!.to === end,
				handOn: true,
				...more,
			});
			// (What the page takes off each piece as it comes in.)
			const own = (tl: Staged) => {
				const { handOn, goneOn, ...rest } = tl;
				return { piece: rest, handOn, goneOn };
			};
			// One director, every piece.
			const own0 = new Map<string, number>();
			stopGoing();
			const straight = parts.map((_, k) => own(stage(asked(k, {}), own0)));
			// (A period's first piece begins afresh, whoever stages it.)
			const fresh = parts.map(
				(part, k) => k === 0 || startsPeriod(game.events, part.from),
			);
			assert.deepEqual(
				straight.map((p) => p.goneOn),
				fresh.map((is) => (is ? "tip" : "kept")),
			);
			// (And its last hands on nothing: nor does the game's.)
			assert.deepEqual(
				straight.map((p) => p.handOn !== undefined),
				parts.map((_, k) => fresh[k + 1] === false),
			);
			// Each piece on a fresh builder: its own staging's modules begun
			// afresh, and nothing of the last but what was handed on.
			vi.resetModules();
			const D = await import("./director.ts");
			const S = await import("./shotSpots.ts");
			const ST = await import("./starts.ts");
			const L = await import("./learned/load.ts");
			const buf: Uint8Array = readFileSync("public/img/possessions/engine.bin");
			const { parseNets: parse } = await import("./learned/nets.ts");
			L.setNets(
				parse(
					buf.buffer.slice(
						buf.byteOffset,
						buf.byteOffset + buf.byteLength,
					) as ArrayBuffer,
				),
			);
			try {
				let goOn: HandOn | undefined = straight[0]!.handOn;
				for (let k = 1; k < parts.length; k++) {
					D.stopGoing();
					const tl = S.withSpots(
						D.compileStaged(asked(k, { goOn: structuredClone(goOn) })),
					);
					ST.startsOf(tl);
					const got = own(tl);
					assert.strictEqual(
						got.goneOn,
						fresh[k] ? "tip" : "handed",
						`piece ${k}`,
					);
					assert.strictEqual(
						firstDiff(straight[k]!.piece, got.piece),
						undefined,
						`piece ${k}`,
					);
					goOn = got.handOn;
				}
				// (Handed on from another game, or from past the piece: not
				// taken up - the game gone through from the tip.)
				D.stopGoing();
				const other = D.compileStaged({
					...asked(2, {}),
					goOn: { ...straight[1]!.handOn!, key: "another game" },
				});
				assert.strictEqual(other.goneOn, "tip");
				D.stopGoing();
				const past = D.compileStaged(asked(1, { goOn: straight[2]!.handOn }));
				assert.strictEqual(past.goneOn, "tip");
			} finally {
				L.setNets(undefined);
				D.stopGoing();
			}
			assert.deepEqual(Object.fromEntries(own0), {});
		},
		240_000,
	);

	// IN ANOTHER BROWSER, whose own sums are a bit off this one's - from the
	// moment its scripts load (what they work out as they do is staged with
	// too), and with a part of the game drawn there before the next is staged
	// (what drawing leaves kept is not staged with).
	test.each([
		{ possession: false, what: "the plays" },
		{ possession: true, what: "the possession sim" },
	])(
		"a part is the same part staged in another browser ($what)",
		async ({ possession }) => {
			const seed = `browser-${possession}`;
			const game = {
				...fakeGame(seed, 40),
				gid: gidOf(seed),
				step: true,
				possession,
				learned: true,
			};
			const asked = partsOf(game.events)
				.slice(0, 2)
				.map((part) => ({ ...game, part, last: false }));
			const buf: Uint8Array = readFileSync("public/img/possessions/engine.bin");
			const staged = async (draw: boolean) => {
				vi.resetModules();
				const [D, S, ST, L, N, E] = await Promise.all([
					import("./director.ts"),
					import("./shotSpots.ts"),
					import("./starts.ts"),
					import("./learned/load.ts"),
					import("./learned/nets.ts"),
					import("./evaluate.ts"),
				]);
				L.setNets(
					N.parseNets(
						buf.buffer.slice(
							buf.byteOffset,
							buf.byteOffset + buf.byteLength,
						) as ArrayBuffer,
					),
				);
				return asked.map((input) => {
					const tl = S.withSpots(D.compileStaged(structuredClone(input)));
					ST.startsOf(tl);
					const piece = structuredClone(tl);
					if (draw) {
						const t0 = tl.beats[0]!.t;
						for (let t = t0; t < t0 + 20_000; t += 50) {
							for (const pid of tl.tracks.keys()) {
								E.evalPlayer(tl, pid, t);
							}
						}
					}
					return piece;
				});
			};
			const here = await staged(false);
			const back = anotherBrowser();
			let there: Staged[];
			try {
				there = await staged(true);
			} finally {
				back();
			}
			for (const [k, piece] of here.entries()) {
				assert.isAbove(piece.beats.length, 5);
				assert.strictEqual(firstDiff(piece, there[k]!), undefined, `part ${k}`);
			}
		},
		240_000,
	);

	// SHARED OUT BETWEEN TWO BUILDERS (see stager.ts's HALVES): one lays a
	// piece out, the other plays it out from there - each begun afresh,
	// nothing of the other's but what is sent between them - and the piece is
	// the very one a builder staging it alone makes. And its men's strides,
	// worked out on the page a moment at a time as the game is shown (see
	// starts.ts's startsBy), the very ones worked out where it is staged all
	// at once. On a game the real sim played.
	test("a piece shared out between two builders is the same piece", async () => {
		const real = await realGame();
		const events = structuredClone(real.events);
		pickShotSpots(events, 4343);
		const game = {
			events: withShotsAt(events),
			players: real.players,
			gid: 4343,
			step: true,
			possession: true,
			floor: false,
			learned: true,
			moves: false,
		};
		// (Its first two, gone on from, and the next as if it were the last:
		// with nothing after it.)
		const asked = partsOf(game.events)
			.slice(0, 3)
			.map((part, k) => ({ ...game, part, last: k === 2, handOn: true }));
		const own = ({ handOn: _handOn, goneOn: _goneOn, ...piece }: Staged) =>
			piece;
		const buf: Uint8Array = readFileSync("public/img/possessions/engine.bin");
		const fresh = async (nets: boolean) => {
			vi.resetModules();
			const [D, S, R, L, N, T] = await Promise.all([
				import("./director.ts"),
				import("./shotSpots.ts"),
				import("./runs.ts"),
				import("./learned/load.ts"),
				import("./learned/nets.ts"),
				import("./stagingTick.ts"),
			]);
			if (nets) {
				L.setNets(
					N.parseNets(
						buf.buffer.slice(
							buf.byteOffset,
							buf.byteOffset + buf.byteLength,
						) as ArrayBuffer,
					),
				);
			}
			return { ...D, ...S, ...R, ...T };
		};
		stopGoing();
		const alone = asked.map((input) => {
			const tl = withSpots(compileStaged(input));
			return { piece: structuredClone(own(tl)), starts: startsOf(tl) };
		});
		const lead = await fresh(false);
		const mate = await fresh(true);
		let joined = 0;
		for (const [k, input] of asked.entries()) {
			// (Its director told as its lines are gone through.)
			let told = false;
			lead.setStagedEarly(() => {
				told = true;
			});
			const laid = structuredClone(lead.compileLaid(structuredClone(input)));
			lead.setStagedEarly(undefined);
			assert.strictEqual(told, k < 2);
			const tl = mate.withSpots(
				mate.compilePlayed(structuredClone(input), laid),
			);
			const sent = structuredClone(mate.packedForPage(tl).value);
			const by = startsBy(sent);
			let starts: Starts | undefined;
			let looks = 0;
			while (!starts) {
				let left = k + 2;
				starts = by(() => --left > 0);
				looks += 1;
			}
			assert.isAbove(looks, 20);
			joined += tl.live ? 1 : 0;
			assert.strictEqual(
				firstDiff(alone[k]!.piece, own(tl)),
				undefined,
				`piece ${k}`,
			);
			assert.strictEqual(
				firstDiff(alone[k]!.starts, starts),
				undefined,
				`strides ${k}`,
			);
		}
		assert.isAbove(joined, 0);
		// (And the last of them by a builder come to it from the tip, where the
		// one before changes over to it worked out by itself.)
		stopGoing();
		const late = withSpots(compileStaged(asked[2]!));
		assert.strictEqual(firstDiff(alone[2]!.piece, own(late)), undefined);
		stopGoing();
	}, 240_000);

	// The same, on a game the real sim played - a made-up game never shows
	// what a real quarter's first seconds do to each man's turning and steps
	// (a recap clip of them had men facing the wrong way till 933). Over the
	// next minute and a half, his head's turn too - a glance back over his
	// shoulder at the ball is decided looking a second ahead (see
	// evaluate.ts's glanceOf).
	test("a clip from a quarter's first seconds is the game's own, on a real game", async () => {
		const real = await realGame();
		const gid = 4242;
		const events = structuredClone(real.events);
		pickShotSpots(events, gid);
		const game = {
			events: withShotsAt(events),
			players: real.players,
			gid,
			gender: "male" as const,
			step: true,
			possession: false,
			floor: false,
			learned: true,
			moves: false,
		};
		const parts = partsOf(game.events);
		const end = parts.at(-1)!.to;
		const own = new Map<string, number>();
		const staged = (k: number) =>
			stage({ ...game, part: parts[k]!, last: parts[k]!.to === end }, own);
		const k = periodStarts(game.events, parts)[1]!;
		const first = parts
			.slice(0, k)
			.map((_, i) => staged(i))
			.reduce((a, b) => mergeCourt(a, b));
		const alone = staged(k);
		assert.deepEqual(Object.fromEntries(own), {});
		const into = mergeCourt(first, structuredClone(alone));
		const at = alone.from!;
		let far = 0;
		let round = 0;
		let looked = 0;
		let looks = 0;
		for (let t = at + 1200; t < at + 90_000; t += 100) {
			for (const pid of alone.tracks.keys()) {
				const a = evalPlayer(alone, pid, t);
				const b = evalPlayer(into, pid, t);
				if (a.shown) {
					far = Math.max(far, Math.hypot(a.x - b.x, a.y - b.y));
					round = Math.max(
						round,
						Math.abs(
							Math.atan2(Math.sin(a.yaw - b.yaw), Math.cos(a.yaw - b.yaw)),
						),
					);
					looked = Math.max(looked, Math.abs((a.look ?? 0) - (b.look ?? 0)));
					looks += a.look ? 1 : 0;
				}
			}
		}
		assert.isBelow(far, 0.01);
		assert.isBelow(round, 0.01);
		// (Degrees.)
		assert.isAbove(looks, 1000);
		assert.isBelow(looked, 0.01);
	}, 240_000);

	// AND TWO PARTS OF A PERIOD, CUT BETWEEN TWO FREE THROWS (see partsOf) OR
	// JOINED LIVE (see parts.ts, A LIVE JOIN): the second put on the end of the first goes on from it with
	// nobody hopping across the cut - each man on from the game so far's
	// walk to his spot on the lane, or the part's, where the two meet (see
	// parts.ts's runsJoinAt: joined where the part takes over, a lane man
	// went a foot between two frames, and one stood six feet off his spot
	// till his next run had him there). No faster than a man runs - a fifth
	// of a foot a frame either side of the cut - and, once every man has
	// set off on the part's next run of his, the part on its own (a clip of
	// it) is the game played on into it: every man on the very same way, and
	// drawn on it within a couple of inches - his steps taken up afresh from
	// the cut, and his hips riding on them (see moves/weight.ts).
	test("the parts of a period go on into each other, nobody hopping at the cut", async () => {
		const real = await realGame();
		const gid = 4242;
		const events = structuredClone(real.events);
		pickShotSpots(events, gid);
		const game = {
			events: withShotsAt(events),
			players: real.players,
			gid,
			gender: "male" as const,
			step: true,
			possession: true,
			floor: false,
			learned: true,
			moves: false,
		};
		const parts = partsOf(game.events);
		const own = new Map<string, number>();
		const staged = (k: number) =>
			stage({ ...game, part: parts[k]!, last: false }, own);
		// (The first of each kind.)
		const kinds = parts.map((part, k) =>
			k === 0 || startsPeriod(game.events, part.from)
				? ""
				: joinsLive(game.events, part.from - 1)
					? "live"
					: "line",
		);
		// (Joined live, as long either side of it as it has anybody on his way
		// to it: the ball in play, men sprint soon after.)
		for (const [kind, most, near] of [
			["line", 0.4, 3000],
			["live", 0.5, 1500],
		] as const) {
			const k = kinds.indexOf(kind);
			assert.isAbove(k, 0, kind);
			const first = staged(k - 1);
			const alone = staged(k);
			const into = mergeCourt(first, structuredClone(alone));
			const at = alone.from!;
			let hop = 0;
			let far = 0;
			let rode = 0;
			for (const pid of alone.tracks.keys()) {
				for (let t = at - near; t < at + near; t += 20) {
					const a = evalPlayer(into, pid, t);
					const b = evalPlayer(into, pid, t + 20);
					if (a.shown && b.shown) {
						hop = Math.max(hop, Math.hypot(b.x - a.x, b.y - a.y));
					}
				}
				for (let t = at + 6000; t < at + 40_000; t += 100) {
					const a = evalPlayer(alone, pid, t);
					const b = evalPlayer(into, pid, t);
					if (a.shown) {
						rode = Math.max(rode, Math.hypot(a.x - b.x, a.y - b.y));
						const p = whereIs(alone, pid, t);
						const q = whereIs(into, pid, t);
						far = Math.max(far, Math.hypot(p.x - q.x, p.y - q.y));
					}
				}
			}
			assert.isBelow(hop, most, kind);
			assert.isBelow(far, 0.01, kind);
			assert.isBelow(rode, 0.2, kind);
		}
	}, 240_000);

	// A recap's plays from two periods with none between them (see
	// stageCourt.ts's stageLines): the period between left out, the later
	// period put straight on the end of the earlier one - and played just as
	// that period staged on its own, the game's own (the test above), from
	// as soon into it as a clip is let start without the period before it
	// (CLIP_LEAD_IN). (Before then the men walking out of the break before
	// it come from where the earlier period left them: 3.4 s, on this game.)
	test("a period put on the end of one two before it is the game's own", async () => {
		const real = await realGame();
		const gid = 4242;
		const events = structuredClone(real.events);
		pickShotSpots(events, gid);
		const game = {
			events: withShotsAt(events),
			players: real.players,
			gid,
			gender: "male" as const,
			step: true,
			possession: false,
			floor: false,
			learned: true,
			moves: false,
		};
		const parts = partsOf(game.events);
		const end = parts.at(-1)!.to;
		const own = new Map<string, number>();
		const staged = (k: number) =>
			stage({ ...game, part: parts[k]!, last: parts[k]!.to === end }, own);
		const periods = periodStarts(game.events, parts);
		const first = parts
			.slice(0, periods[1])
			.map((_, i) => staged(i))
			.reduce((a, b) => mergeCourt(a, b));
		// (Each the page's own copy, as it is sent it: not the one its
		// strides were worked out on - see starts.ts - what that worked out
		// of it kept with it, a turn read before them.)
		const staged2 = staged(periods[2]!);
		const alone = structuredClone(staged2);
		const into = mergeCourt(first, structuredClone(staged2));
		const at = alone.from!;
		let far = 0;
		let round = 0;
		let shown = 0;
		for (let t = at + CLIP_LEAD_IN; t < at + 90_000; t += 100) {
			for (const pid of alone.tracks.keys()) {
				const a = evalPlayer(alone, pid, t);
				const b = evalPlayer(into, pid, t);
				if (a.shown) {
					shown += 1;
					far = Math.max(far, Math.hypot(a.x - b.x, a.y - b.y));
					round = Math.max(
						round,
						Math.abs(
							Math.atan2(Math.sin(a.yaw - b.yaw), Math.cos(a.yaw - b.yaw)),
						),
					);
				}
			}
		}
		assert.isAbove(shown, 1000);
		assert.isBelow(far, 0.01);
		assert.isBelow(round, 0.01);
	}, 240_000);

	// AND HANDED TO THE PAGE WITH EACH MAN'S RUNS PACKED (see runs.ts): the
	// very game the page played with them as lists - every number of every
	// man and the ball, frame after frame through two real periods of the
	// new possession sim, and cut about in them as key plays are, the runs
	// let go of and made again as they are looked at.
	test("a real game handed to the page packed is the very same game", async () => {
		const real = await realGame();
		const gid = 4243;
		const events = structuredClone(real.events);
		pickShotSpots(events, gid);
		const game = {
			events: withShotsAt(events),
			players: real.players,
			gid,
			gender: "male" as const,
			step: true,
			possession: true,
			floor: false,
			learned: true,
			moves: false,
		};
		const parts = partsOf(game.events);
		let listed: Staged | undefined;
		let packed: Staged | undefined;
		// (The first two periods, in pieces - see partsOf.)
		const third = periodStarts(game.events, parts)[2]!;
		for (let k = 0; k < third; k++) {
			// As the worker does it: the part sent, then its strides worked out
			// from it and sent after.
			const tl = withSpots(
				compileStaged({ ...game, part: parts[k]!, last: false }),
			);
			const asLists = structuredClone(tl);
			const sent = packedForPage(tl);
			const asPacked = structuredClone(sent.value, {
				transfer: sent.transfer,
			});
			const starts = startsOf(tl);
			withStarts(asLists, structuredClone(starts));
			withStarts(asPacked, structuredClone(starts));
			assert.isAbove(runsPacked(asPacked), 1000);
			listed = listed ? mergeCourt(listed, asLists) : asLists;
			packed = packed ? mergeCourt(packed, asPacked) : asPacked;
		}
		const roster = [...listed!.tracks.keys()]
			.filter((pid) => pid >= 0)
			.map((pid) => ({ pid }));
		const body = bodyOf(79, 215, MESH_BUILD);
		const f64 = new Float64Array(1);
		const u32 = new Uint32Array(f64.buffer);
		const played = (tl: Staged) => {
			const prints: number[] = [];
			let h = 0;
			const walk = (v: unknown, depth: number) => {
				if (typeof v === "number") {
					f64[0] = v;
					h = Math.imul(h ^ u32[0]!, 16777619) ^ u32[1]!;
				} else if (typeof v === "boolean") {
					h = Math.imul(h ^ (v ? 1 : 2), 16777619);
				} else if (
					typeof v === "object" &&
					v !== null &&
					depth < 6 &&
					!(ArrayBuffer.isView(v) && (v as Float64Array).length > 64)
				) {
					for (const x of Object.values(v)) {
						walk(x, depth + 1);
					}
				}
			};
			const frame = (t: number, cut: boolean) => {
				h = 0x811c9dc5;
				const m = withBaskets(switchedAt(tl, t), () =>
					momentAt(tl, t, roster, () => body, undefined, cut),
				);
				walk(m.players, 0);
				walk(m.ball, 0);
				prints.push(h);
			};
			for (let t = 0; t < tl.end; t += 400) {
				frame(t, false);
			}
			for (const at of [0.13, 0.71, 0.32, 0.9, 0.55]) {
				const t = Math.round(at * tl.end);
				frame(t, true);
				for (let i = 1; i < 60; i++) {
					frame(t + i * 33, false);
				}
			}
			return prints;
		};
		const a = played(listed!);
		const b = played(packed!);
		// (Made again only round what was looked at last, not the game.)
		assert.isBelow(runsKept(), runsPacked(packed!) / 4);
		const first = a.findIndex((x, i) => x !== b[i]);
		assert.strictEqual(first, -1, `frame ${first} of ${a.length}`);
	}, 600_000);

	// And staged by Safari's engine (JavaScriptCore, every iPhone browser) as
	// by Chrome's (V8): a real game's first period, every staged number to the
	// bit, and played the same to within an inch. Where bun (JavaScriptCore)
	// is installed - the whole game, and the possession sim's, are the
	// sameEngines tool's (tools/court3d-tape/sameEngines.test.ts).
	test("a real game's first period, staged by Safari's engine and by Chrome's", async (ctx) => {
		const run = await importNode(
			new URL("../../../../../tools/court3d-tape/sameEnginesRun.ts", here).href,
		);
		const bun: string | undefined = run.bunPath();
		if (!bun) {
			ctx.skip();
			return;
		}
		const { tmpdir } = await importNode("node:os");
		const { writeFileSync } = await importNode("node:fs");
		const { execPath } = await importNode("node:process");
		const out = `${tmpdir()}/same-engines-period`;
		const script: string = await run.bundleSameEngines(out);
		const gamePath = `${out}/real_11.json`;
		writeFileSync(gamePath, JSON.stringify(await realGame()));
		const [chrome, safari] = await run.stageInEngines(
			[execPath, bun],
			script,
			gamePath,
			{ out, parts: 1, every: 1000 },
		);
		const { parted, worst, worstAt } = run.enginesApart(chrome, safari);
		assert.deepEqual(parted, []);
		assert.isBelow(worst, 1 / 12, worstAt);
	}, 240_000);
});
