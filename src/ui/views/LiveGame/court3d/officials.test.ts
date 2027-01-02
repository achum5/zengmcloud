import { assert, describe, test } from "vitest";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import { ballSpot, lastIndex } from "./crewSense.ts";
import type { CourtTimeline } from "./director.ts";
import { cameraCuts, offenseAt, shownAt, whereIs } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import { atBreakOfficial, atThrowIn, COURT_H, COURT_W } from "./geometry.ts";
import { officialsAt, officialsPlanAt } from "./officials.ts";
import { depthOf, givenAt, shooterSpot, strongOf } from "./officialsPlan.ts";
import { compile, gidOf } from "./testGame.ts";

const CREW = [0, 1, 2] as const;
const games = new Map<string, CourtTimeline>();
const game = (seed: string): CourtTimeline => {
	let tl = games.get(seed);
	if (!tl) {
		games.set(seed, (tl = compile(seed).tl));
	}
	return tl;
};
const refsOf = (seed: string) =>
	crewFor(gidOf(seed), undefined, undefined).filter((m) => m.role === "ref");
const median = (xs: number[]) =>
	xs.sort((a, b) => a - b)[Math.floor(xs.length / 2)]!;

// The three of them, measured on film of an NBA crew (an uncut final, 1080p
// from the TV seat): where the lead, the slot and the trail are with the ball
// set up in the frontcourt.
describe("3D officials", () => {
	test("each is where NBA film has him, half court: lead, slot and trail", () => {
		const lead: number[] = [];
		const slot: number[] = [];
		const trail: number[] = [];
		let inLane = 0;
		let table = 0;
		let across = 0;
		const tl = game("a");
		for (let t = 5000; t < tl.end; t += 400) {
			const type = tl.beats[lastIndex(tl.beats, t, (b) => b.preStart)]?.type;
			if (!type?.startsWith("fga")) {
				continue;
			}
			const team = offenseAt(tl, t);
			// (Set up a while: not still coming up the floor.)
			if (
				[0, 1500, 3000].some(
					(ago) =>
						offenseAt(tl, t - ago) !== team ||
						depthOf(team, ballSpot(tl, t - ago)) > 34,
				)
			) {
				continue;
			}
			const s = officialsPlanAt(tl, t);
			const at = officialsAt(tl, t);
			lead.push(-depthOf(team, at[s.lead]!));
			slot.push(depthOf(team, at[s.slot]!));
			trail.push(depthOf(team, at[s.trail]!));
			inLane += Math.abs(at[s.lead]!.y - COURT_H / 2) < 8 ? 1 : 0;
			table += s.side > 0 ? 1 : 0;
			// (Off on his own on the far side of the floor from the other two -
			// but for a moment as he takes over there.)
			across += strongOf(s.side, at[s.slot]!) < 0 ? 1 : 0;
		}
		assert.isAbove(lead.length, 100);
		assert.closeTo(median(lead), 2.1, 1);
		assert.closeTo(median(slot), 19.7, 2.5);
		assert.closeTo(median(trail), 32, 4);
		assert.isAbove(across / slot.length, 0.9);
		assert.isBelow(inLane / lead.length, 0.15);
		assert.isAbove(table / lead.length, 0.55);
	}, 120_000);

	test("his planted foot stays where it is, and he never goes through a man", () => {
		const tl = game("a");
		const refs = refsOf("a");
		const cuts = cameraCuts(tl);
		let through = 0;
		let frames = 0;
		let was: ReturnType<typeof crewAt>["states"] | undefined;
		for (let t = 5000; t < 400_000; t += 33) {
			const now = crewAt(tl, t, refs).states;
			const cut = cuts.some((c) => c > t - 60 && c <= t + 20);
			const men = [...tl.tracks.values()]
				.filter((tr) => shownAt(tl, tr.pid, t))
				.map((tr) => whereIs(tl, tr.pid, t));
			now.forEach((r, i) => {
				frames += 1;
				through += men.some((p) => Math.hypot(p.x - r.x, p.y - r.y) < 1)
					? 1
					: 0;
				r.feet?.forEach((f, k) => {
					const q = was?.[i]?.feet?.[k];
					if (!cut && q?.down && f.down) {
						assert.isBelow(
							Math.hypot(f.x - q.x, f.y - q.y),
							0.05,
							`${r.pid} ${t}`,
						);
					}
				});
			});
			was = now;
		}
		assert.isBelow(through / frames, 0.0025);
	}, 240_000);

	test("he sees play coming: nobody is ever within a foot and a half of him", () => {
		const tl = game("a");
		for (let t = 5000; t < 400_000; t += 33) {
			const men = [...tl.tracks.values()]
				.filter((tr) => shownAt(tl, tr.pid, t))
				.map((tr) => whereIs(tl, tr.pid, t));
			for (const r of officialsAt(tl, t)) {
				for (const p of men) {
					assert.isAbove(Math.hypot(p.x - r.x, p.y - r.y), 1.5, `${t}`);
				}
			}
		}
	}, 120_000);

	test("the three of them keep out of each other, and out of the photographers", () => {
		const tl = game("a");
		const photos = crewFor(gidOf("a"), undefined, undefined).filter(
			(m) => m.role === "photo",
		);
		assert.isAbove(photos.length, 5);
		let looks = 0;
		let on = 0;
		let among = 0;
		for (let t = 5000; t < 400_000; t += 100) {
			const at = officialsAt(tl, t);
			for (const [i, a] of at.entries()) {
				looks += 1;
				on += at.some((b, j) => j > i && Math.hypot(a.x - b.x, a.y - b.y) < 1.2)
					? 1
					: 0;
				among += photos.some(
					(m) => Math.hypot(a.x - m.spot!.x, a.y - m.spot!.y) < 1.7,
				)
					? 1
					: 0;
			}
		}
		assert.isBelow(on / looks, 0.001);
		assert.isBelow(among / looks, 0.001);
	}, 120_000);

	test("his feet are under him: all through a quarter, and wherever the game is jumped to", () => {
		const refs = refsOf("a");
		const under = (tl: CourtTimeline, t: number) => {
			for (const st of crewAt(tl, t, refs).states) {
				for (const f of st.feet ?? []) {
					assert.isBelow(
						Math.hypot(f.x - st.x, f.y - st.y),
						4.2,
						`${st.pid} at ${t}`,
					);
				}
			}
		};
		const tl = game("a");
		for (let t = 0; t < 400_000; t += 100) {
			under(tl, t);
		}
		// (Ahead a little, a lot, and back - on a game nobody has watched any
		// of.)
		const fresh = compile("a").tl;
		let t = 0;
		for (const by of [55, 35, 80, -60, 45, 130, -200, 58, 30, 41, 90, -20]) {
			t += by * 1000;
			for (let k = 0; k < 20; k++) {
				under(fresh, t + k * 50);
			}
		}
	}, 240_000);

	test("the lead and the trail trade ends as the ball does, none of them the length of the floor twice", () => {
		const tl = game("b");
		let trades = 0;
		for (const [t] of tl.poss) {
			if (t < 10_000) {
				continue;
			}
			const type = tl.beats[lastIndex(tl.beats, t, (b) => b.preStart)]?.type;
			if (type !== "drb" && type !== "stl") {
				continue;
			}
			const a = officialsPlanAt(tl, t - 100);
			const b = officialsPlanAt(tl, t + 100);
			if (a.slot === b.slot && a.side === b.side) {
				assert.strictEqual(b.lead, a.trail, `${t}`);
				assert.strictEqual(b.trail, a.lead, `${t}`);
				trades += 1;
			}
		}
		assert.isAbove(trades, 20);
	}, 120_000);

	// The ball tossed to an official after a whistle, or over a timeout, is
	// never left hanging there for him: he has it in his hands, and gives it
	// to the man taking it out.
	test("the ball goes in out of an official's hands", () => {
		let handed = 0;
		let there = 0;
		let breaks = 0;
		let held = 0;
		for (const seed of ["a", "b"]) {
			const tl = game(seed);
			const refs = refsOf(seed);
			const has = (t: number, x: number, y: number) =>
				crewAt(tl, t, refs).states.some(
					(r) => r.holding && Math.hypot(r.x - x, r.y - y) < 2,
				);
			tl.ball.forEach((s, i) => {
				if (s.kind !== "fly" || "pid" in s.to || !("pid" in s.from)) {
					return;
				}
				const { x, y } = s.to;
				if (atThrowIn(s.to)) {
					handed += 1;
					const to = tl.ball
						.slice(i + 1)
						.find((g) => g.kind === "fly" && "pid" in g.to);
					assert.isTrue(to?.kind === "fly" && !("pid" in to.from));
					there += has(s.t1 + 150, x, y) ? 1 : 0;
				} else if (atBreakOfficial(s.to)) {
					breaks += 1;
					held += has((s.t1 + tl.ball[i + 1]!.t0) / 2, x, y) ? 1 : 0;
				}
			});
		}
		assert.isAbove(handed, 10);
		// (Six games: 79 of 86. The others he is still on his way to.)
		assert.isAtLeast(there, handed * 0.85);
		assert.isAbove(breaks, 6);
		assert.strictEqual(held, breaks);
	}, 120_000);

	test("the ball got and given straight on, no time in his hands: to where they are, and from there", () => {
		const tl = game("a");
		const crew = refsOf("a");
		const ball = [...tl.ball];
		const given: number[] = [];
		for (let i = 1; i < ball.length && given.length < 40; i++) {
			const to = ball[i - 1]!;
			const on = ball[i]!;
			if (
				to.kind === "fly" &&
				!("pid" in to.to) &&
				on.kind === "fly" &&
				!("pid" in on.from) &&
				Math.hypot(on.from.x - to.to.x, on.from.y - to.to.y) < 0.01
			) {
				ball[i - 1] = { ...to, t1: on.t0 };
				given.push(on.t0);
			}
		}
		const straight = { ...tl, ball };
		const off = (t: number) => crewAt(straight, t, crew).ballOff;
		let n = 0;
		for (const t of given) {
			const before = off(t - 0.02);
			const after = off(t);
			if (before && after) {
				n += 1;
				for (const k of ["x", "y", "z"] as const) {
					assert.closeTo(before[k], after[k], 0.05);
				}
			}
		}
		assert.isAbove(n, 3);
	});

	test("a foul gets a fist, anything else an open hand; a three tried an arm up", () => {
		let fists = 0;
		let hands = 0;
		let tried = 0;
		let threes = 0;
		for (const seed of ["a", "b"]) {
			const tl = game(seed);
			const refs = refsOf(seed);
			const doing = (t: number) =>
				crewAt(tl, t, refs).states.map((r) => r.anim);
			for (const f of tl.fx) {
				if (f.kind !== "whistle" || fastAt(tl, f.t) > 1.01) {
					continue;
				}
				if (f.call === "foul" || f.call === "shootingFoul") {
					assert.include(doing(f.t + 400), "signalUp", `${seed} ${f.t}`);
					fists += 1;
				} else if (f.call === "out" || f.call === "travel") {
					assert.include(doing(f.t + 400), "signalStop", `${seed} ${f.t}`);
					hands += 1;
				}
			}
			for (const b of tl.beats) {
				if (b.type === "fgaTp") {
					threes += 1;
					tried += doing(b.actionStart + 500).includes("signalTry") ? 1 : 0;
				}
			}
		}
		assert.isAbove(fists, 6);
		assert.isAbove(hands, 6);
		assert.isAtLeast(tried, threes * 0.7);
	}, 120_000);

	// The shooter with the ball at the line: the two behind him are where they
	// belong and stand there, and nobody has walked across close by him.
	test("the other two are set before the shooter has the ball at the line", () => {
		let trips = 0;
		let set = 0;
		// (One in 182 trips of eight games: under the basket as it was called,
		// the lane's sides lined up before he was out from between them.)
		const across = new Set<string>();
		for (const seed of ["a", "b"]) {
			const tl = game(seed);
			const isFt = (i: number) => /^(ft|missFt)$/.test(tl.beats[i]?.type ?? "");
			tl.beats.forEach((b, i) => {
				if (!isFt(i)) {
					return;
				}
				const team = offenseAt(tl, b.actionStart);
				const gives = givenAt(tl, b.preStart, team);
				if (gives === undefined || gives > b.actionStart) {
					return;
				}
				trips += 1;
				const { lead } = officialsPlanAt(tl, gives);
				const line = shooterSpot(team);
				const two = CREW.filter((r) => r !== lead);
				let most = 0;
				for (let t = gives - 3000; t < b.actionStart; t += 100) {
					const at = officialsAt(tl, t);
					const then = officialsAt(tl, t - 100);
					for (const r of two) {
						const p = at[r]!;
						const pace = Math.hypot(p.x - then[r]!.x, p.y - then[r]!.y) * 10;
						if (t > gives + 500) {
							most = Math.max(most, pace);
						}
						if (pace > 1.5 && Math.hypot(p.x - line.x, p.y - line.y) < 12) {
							across.add(`${seed} ${b.actionStart | 0}`);
						}
					}
				}
				set += most < 1.5 ? 1 : 0;
			});
		}
		assert.isAtMost(across.size, 1, [...across].join(", "));
		assert.isAbove(trips, 30);
		assert.isAtLeast(set, trips * 0.93);
	}, 120_000);

	test("at the tip the other two are out by a sideline each, whoever is to win it", () => {
		for (const seed of ["a", "b", "c"]) {
			const tl = game(seed);
			const toss = tl.fx.find((f) => f.kind === "toss")!;
			const at = officialsAt(tl, toss.t - 200);
			const two = CREW.filter(
				(r) => Math.hypot(at[r]!.x - COURT_W / 2, at[r]!.y - COURT_H / 2) > 6,
			).map((r) => at[r]!);
			assert.strictEqual(two.length, 2);
			assert.isAbove(Math.abs(two[0]!.y - two[1]!.y), 40);
			assert.closeTo(two[0]!.x + two[1]!.x, COURT_W, 2);
		}
	}, 120_000);
});
