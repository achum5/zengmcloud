import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { compileStaged, type StageInput } from "./director.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { partsOf } from "./parts.ts";
import { withSpots } from "./shotSpots.ts";
import { fakeGame, gidOf } from "./testGame.ts";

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

// What staging runs: the court worker's (src/court) and the page's putting
// the parts together.
const STAGING = ["director.ts", "shotSpots.ts", "learned/load.ts", "parts.ts"];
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
];
// The browser's own in each, not the shared math's.
const NOT_SHARED =
	/\bMath\.(?:cbrt|sinh|cosh|log10|log1p|atanh|asinh|acosh|random)\b|\bDate\.now\b|\bperformance\.now\b|\bnew Date\b/;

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
					// browser's own - through Math.pow instead, the shared one
					// while staging.)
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

	// A part staged as the court worker stages it, with every sum of the
	// device's own that staging might reach for counted.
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
			return withSpots(compileStaged(input));
		} finally {
			for (const [name, f] of was) {
				(Math as any)[name] = f;
			}
			performance.now = now;
			Date.now = dateNow;
		}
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
			const game = { ...fakeGame(seed, 50), gid: gidOf(seed), ...switches };
			const other = { ...fakeGame("same-other", 15), gid: 9, ...switches };
			const parts = partsOf(game.events);
			assert.isAtLeast(parts.length, 3);
			const end = parts.at(-1)!.to;
			const part = (k: number) => ({
				part: parts[k]!,
				last: parts[k]!.to === end,
			});
			const own = new Map<string, number>();
			// A clip: the second part, nothing staged before it.
			const alone = stage({ ...game, ...part(1) }, own);
			// Another game, then the parts either side.
			for (const p of partsOf(other.events)) {
				stage({ ...other, part: p, last: false }, own);
			}
			stage({ ...game, ...part(0) }, own);
			stage({ ...game, ...part(2) }, own);
			const after = stage({ ...game, ...part(1) }, own);
			assert.isAbove(alone.beats.length, 10);
			assert.strictEqual(firstDiff(alone, after), undefined);
			assert.deepEqual(Object.fromEntries(own), {});
		},
		240_000,
	);
});
