import { assert, describe, test } from "vitest";
import { compileCourt, compileCourtPart, type Track } from "./director.ts";
import { evalPlayer, floorSpotOf } from "./evaluate.ts";
import { sameStaging, stagedAs, stagedFully } from "./follow.ts";
import {
	goesOn,
	joinsLive,
	LIVE_GAP,
	mergeCourt,
	partsOf,
	unsorted,
	type Staged,
} from "./parts.ts";
import { runCount, runT1, runToX, runToY } from "./runs.ts";
import { fakeGame, stepped } from "./testGame.ts";
import { shotSpots, withSpots } from "./shotSpots.ts";

// THE GAME A PIECE AT A TIME (see parts.ts): staged a part at a time and
// put together, it is the whole game's - the same lines at the same moments,
// nobody anywhere else at a join than he would be. (Not to the moment: from a
// live join on the men stand where the two parts meet, and the next line
// takes as long as it does from there.)
describe("3D: a game staged a period at a time", () => {
	const { events, players } = fakeGame("parts", 50);
	// (The baskets kept at the one end, as the whole game staged in one
	// piece has them - see halftime.test.ts for them switched.)
	const input = { events, players, gid: 3, step: stepped, oneEnd: true };
	const parts = partsOf(events);

	test("a piece of about a minute, each through a break or a line with time after it", () => {
		assert.isAbove(parts.length, 3);
		assert.strictEqual(parts[0]!.from, 0);
		assert.strictEqual(parts.at(-1)!.to, events.length - 1);
		const clock = (i: number) =>
			(events.slice(i).find((e: any) => typeof e.clock === "number") as any)
				.clock as number;
		let live = 0;
		for (let k = 1; k < parts.length; k++) {
			assert.strictEqual(parts[k]!.from, parts[k - 1]!.to + 1);
			const end = events[parts[k - 1]!.to] as any;
			if (end.type === "period") {
				continue;
			}
			// (No shorter than PIECE_MIN on the clock, nor with under
			// PIECE_LEFT left.)
			const before = k > 1 ? (events[parts[k - 2]!.to] as any) : undefined;
			const began =
				before && before.type !== "period"
					? before.clock
					: clock(parts[k - 1]!.from);
			assert.isAtLeast(began - end.clock, 48);
			assert.isAtLeast(end.clock, 30);
			const next = events
				.slice(parts[k]!.from)
				.find((e: any) => e.type !== "stat" && e.type !== "timeouts") as any;
			live += 1;
			assert.isTrue(joinsLive(events, parts[k - 1]!.to));
			assert.isAtLeast(end.clock - next.clock, LIVE_GAP);
			assert.notInclude(["ft", "missFt"], next.type);
		}
		assert.isAbove(live, 0);
		// (No more than 10 s between any two lines: a piece a period.)
		let at = 0;
		const whole = partsOf(
			events.map((e: any) => ({
				...e,
				...(typeof e.clock === "number" ? { clock: 700 - 10 * at++ } : {}),
			})),
		);
		assert.strictEqual(whole.length, 3);
		// (A reel of highlights, whole.)
		const reel = events.map((e, i) =>
			i === 0 ? { ...e, clipStart: true } : e,
		);
		assert.strictEqual(partsOf(reel).length, 1);
	});

	test("put together: the whole game's lines, moments and men", () => {
		unsorted.clear();
		const staged: Staged[] = [];
		let m: Staged | undefined;
		for (let k = 0; k < parts.length; k++) {
			const tl = withSpots(
				compileCourtPart(input, parts[k]!, k === parts.length - 1),
			);
			tl.staging = 1;
			staged.push(tl);
			const was = m;
			m = m ? mergeCourt(m, tl) : tl;
			if (was) {
				assert.isTrue(goesOn(was, m));
				assert.isAbove(m.beats.length, was.beats.length);
			}
			if (k < parts.length - 1) {
				assert.strictEqual(m.upTo, parts[k]!.to + 1);
			}
		}
		// Every field a director has is one parts.ts knows what to do with
		// at a part's start (kept, or cut back to it - KEPT, CUT): a new one,
		// say which.
		assert.deepEqual([...unsorted], []);
		const whole = compileCourt(input);
		const all = m!;
		assert.isUndefined(all.upTo);
		assert.isUndefined(all.from);
		assert.strictEqual(all.end, staged.at(-1)!.end);
		const lines = (tl: Staged) => tl.beats.map((b) => `${b.i} ${b.type}`);
		// (The line that starts a period is on both sides of the break: see
		// EACH PERIOD BEGINS AFRESH.)
		const again = (line: string) => / (period|overtime)$/.test(line);
		assert.deepEqual(
			lines(all),
			lines(whole).flatMap((line) => (again(line) ? [line, line] : [line])),
		);
		assert.strictEqual(all.gaps?.length, lines(whole).filter(again).length);
		for (let i = 1; i < all.beats.length; i++) {
			assert.isAtLeast(
				all.beats[i]!.actionStart,
				all.beats[i - 1]!.actionStart,
			);
		}
		// Who sits in which chair on the bench: as the game has it - and in a
		// part on its own (a game opened partway through), every man of the
		// bench in his.
		const sat = (tl: Staged) =>
			new Map((tl.chairs ?? []).map((c) => [c.pid, c.chair]));
		assert.deepEqual(
			[...sat(staged.at(-1)!)].sort(([a], [b]) => a - b),
			[...sat(whole as Staged)].sort(([a], [b]) => a - b),
		);
		assert.deepEqual(
			[...sat(all)].sort(([a], [b]) => a - b),
			[...sat(whole as Staged)].sort(([a], [b]) => a - b),
		);
		// The shots, worked out a part at a time where each was staged: the
		// game's, each from where it was let go. (To a hundred millionth of a
		// foot: turned round for the other basket and back, the last digit can
		// differ.)
		const places = (spots: ReturnType<typeof shotSpots>) =>
			spots.map((s) => ({
				...s,
				x: Number(s.x.toFixed(8)),
				y: Number(s.y.toFixed(8)),
			}));
		assert.isAbove(all.spots!.length, 0);
		assert.deepEqual(places(all.spots!), places(shotSpots(all)));
		// (Each part's picture says the game is the same one as the first's.)
		const fp = stagedAs(staged[0]!);
		assert.strictEqual(stagedAs(all), fp);
		// And each part's print, the next part on yet or not: the same, as far
		// as a court has it - two courts a part apart agree.
		const prints: string[] = [];
		let sofar: Staged | undefined;
		for (const tl of staged) {
			sofar = sofar ? mergeCourt(sofar, tl) : tl;
			prints.push(stagedFully(sofar, parts, "2026.12.01.1300"));
		}
		assert.strictEqual(
			prints.at(-1)!.split("|")[1]!.split(",").length,
			parts.length,
		);
		for (const p of prints) {
			assert.isTrue(sameStaging(p, prints.at(-1)!).same, p);
		}
		// Who checks in when, the subs at the start of a period too (on their
		// way to the table in the break before it).
		const ins = (tl: Staged) => (tl.checkIns ?? []).map((c) => c.pid);
		assert.deepEqual(ins(all), ins(whole));
		// In order, and about as much of it as the whole game has.
		for (const tr of all.tracks.values()) {
			for (const list of [tr.moves, tr.acts, tr.arms]) {
				for (let i = 1; i < list.length; i++) {
					assert.isAtLeast(list[i]!.t0, list[i - 1]!.t0);
				}
			}
			for (const list of [tr.faces, tr.looks, tr.shown]) {
				for (let i = 1; i < list.length; i++) {
					assert.isAtLeast(list[i]![0], list[i - 1]![0]);
				}
			}
		}
		// (A ball rattling round the rim: once. Each touch of the iron is a
		// sound of its own, two or eighty of them by how it happens to roll.)
		const much = (
			tl: Staged,
			key: "ball" | "fx" | "poss" | "checkIns" | "sitDowns",
		) => {
			let clank = -Infinity;
			return key === "fx"
				? tl.fx.filter((f) => {
						const again = f.kind === "clank" && f.t - clank < 1500;
						clank = f.kind === "clank" ? f.t : clank;
						return !again;
					}).length
				: (tl[key]?.length ?? 0);
		};
		for (const key of ["ball", "fx", "poss", "checkIns", "sitDowns"] as const) {
			const a = much(all, key);
			const b = much(whole, key);
			assert.isAtLeast(a, b * 0.9, key);
			assert.isAtMost(a, b * 1.1, key);
		}
		// At each join, nobody moves faster than a man can - but at a break
		// where the whole game has him put straight there too (a cut at the
		// restart).
		const lineAt = (tl: Staged, i: number) =>
			tl.beats.find((b) => b.i >= i)!.preStart;
		const fastest = (tl: Staged, pid: number, at: number) => {
			let most = 0;
			let prev = evalPlayer(tl, pid, at - 3000);
			for (let t = at - 2950; t <= at + 3000; t += 50) {
				const p = evalPlayer(tl, pid, t);
				most = Math.max(most, Math.hypot(p.x - prev.x, p.y - prev.y) / 0.05);
				prev = p;
			}
			return most;
		};
		let live = 0;
		let ends = 0;
		staged.forEach((part, k) => {
			if (k === 0) {
				return;
			}
			const at = part.enters ?? part.from!;
			live += part.live ? 1 : 0;
			const there =
				at + lineAt(whole, parts[k]!.from) - lineAt(all, parts[k]!.from);
			for (const pid of whole.tracks.keys()) {
				if (pid < 0) {
					continue;
				}
				if (fastest(all, pid, at) > 35) {
					assert.isFalse(part.live === true, `${pid} at ${at}, live`);
					assert.isAbove(fastest(whole, pid, there), 35, `${pid} at ${at}`);
				}
				// Joined with the game going on: the two parts bring him to the
				// very same place there, each worked out by itself (and have
				// him there but for how each rounds the corner into its own
				// next run of his).
				if (part.live) {
					const was = staged[k - 1]!.tracks.get(pid)!;
					const is = part.tracks.get(pid)!;
					const a = floorSpotOf(was, at);
					const b = floorSpotOf(is, at);
					assert.strictEqual(a === undefined, b === undefined);
					if (a && b) {
						assert.isBelow(Math.hypot(a.x - b.x, a.y - b.y), 0.4);
					}
					const to = (tr: Track) =>
						Array.from({ length: runCount(tr) }, (_, n) => n)
							.filter((n) => Math.abs(runT1(tr, n) - at) < 1)
							.map((n) => ({ x: runToX(tr, n), y: runToY(tr, n) }))[0];
					const c = to(was);
					const d = to(is);
					if (c && d) {
						ends += 1;
						assert.closeTo(c.x, d.x, 0.01, `${pid} at ${at}`);
						assert.closeTo(c.y, d.y, 0.01, `${pid} at ${at}`);
					}
				}
			}
		});
		assert.isAbove(ends, 0);
		assert.isAbove(live, 0);
	}, 600_000);
});
