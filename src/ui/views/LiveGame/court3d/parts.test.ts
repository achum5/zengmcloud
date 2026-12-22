import { assert, describe, test } from "vitest";
import { compileCourt, compileCourtPart } from "./director.ts";
import { evalPlayer } from "./evaluate.ts";
import { sameStaging, stagedAs, stagedFully } from "./follow.ts";
import { goesOn, mergeCourt, partsOf, unsorted, type Staged } from "./parts.ts";
import { fakeGame, stepped } from "./testGame.ts";
import { shotSpots, withSpots } from "./shotSpots.ts";

// THE GAME A PIECE AT A TIME (see parts.ts): staged a part at a time and
// put together, it is the whole game's - the same lines at the same moments,
// nobody anywhere else at a join than he would be.
describe("3D: a game staged a period at a time", () => {
	const { events, players } = fakeGame("parts", 50);
	// (The baskets kept at the one end, as the whole game staged in one
	// piece has them - see halftime.test.ts for them switched.)
	const input = { events, players, gid: 3, step: stepped, oneEnd: true };
	const parts = partsOf(events);

	test("a piece of a few minutes, each through a break or the first of two free throws", () => {
		assert.isAbove(parts.length, 3);
		assert.strictEqual(parts[0]!.from, 0);
		assert.strictEqual(parts.at(-1)!.to, events.length - 1);
		const clock = (i: number) =>
			(events.slice(i).find((e: any) => typeof e.clock === "number") as any)
				.clock as number;
		let cuts = 0;
		for (let k = 1; k < parts.length; k++) {
			assert.strictEqual(parts[k]!.from, parts[k - 1]!.to + 1);
			const end = events[parts[k - 1]!.to] as any;
			if (end.type === "period") {
				continue;
			}
			// (Between the free throws of one trip to the line, no shorter
			// than PIECE_MIN on the clock, nor with under PIECE_LEFT left.)
			cuts += 1;
			assert.include(["ft", "missFt"], end.type);
			const next = events
				.slice(parts[k]!.from)
				.find((e: any) => e.type !== "stat") as any;
			assert.include(["ft", "missFt"], next.type);
			assert.strictEqual(next.pid, end.pid);
			assert.isAtLeast(clock(parts[k - 1]!.from) - end.clock, 90);
			assert.isAtLeast(end.clock, 30);
		}
		assert.isAbove(cuts, 0);
		// (No trip with two shots by one man in it: a piece a period.)
		let n = 0;
		const whole = partsOf(
			events.map((e: any) =>
				(e.type === "ft" || e.type === "missFt") && n++ % 2 === 1
					? { ...e, pid: -1 }
					: e,
			),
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
		assert.strictEqual(all.end, whole.end);
		assert.deepEqual(all.beats, whole.beats);
		// Who sits in which chair on the bench: as the game has it - and in a
		// part on its own (a game opened partway through), every man of the
		// bench in his.
		assert.deepEqual(all.chairs, whole.chairs);
		const sat = (tl: Staged) =>
			new Map((tl.chairs ?? []).map((c) => [c.pid, c.chair]));
		assert.deepEqual(
			[...sat(staged.at(-1)!)].sort(([a], [b]) => a - b),
			[...sat(whole as Staged)].sort(([a], [b]) => a - b),
		);
		// The shots, worked out a part at a time where each was staged: the
		// game's, each from where it was let go.
		assert.isAbove(all.spots!.length, 0);
		assert.deepEqual(all.spots, shotSpots(all));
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
		const ins = (tl: Staged) =>
			(tl.checkIns ?? []).map((c) => `${c.pid}@${Math.round(c.t0)}`);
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
		for (const key of ["ball", "fx", "poss", "checkIns", "sitDowns"] as const) {
			const a = all[key]?.length ?? 0;
			const b = whole[key]?.length ?? 0;
			assert.isAtLeast(a, b * 0.9, key);
			assert.isAtMost(a, b * 1.1, key);
		}
		// At each join, nobody moves faster than a man can - but where the
		// whole game has him put straight there too (a cut at the restart).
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
		for (const part of staged.slice(1)) {
			const at = part.from!;
			for (const pid of whole.tracks.keys()) {
				if (pid < 0) {
					continue;
				}
				if (fastest(all, pid, at) > 35) {
					assert.isAbove(fastest(whole, pid, at), 35, `${pid} at ${at}`);
				}
			}
		}
	}, 600_000);
});
