import { assert, beforeAll, describe, test } from "vitest";
import { compileField, type FieldTimeline, type Play } from "./director.ts";
import { momentAt } from "./evaluate.ts";
import { dist, type Pt } from "./geometry.ts";
import { gridironBody, gridironState } from "./gridiron.ts";
import { lockedUp } from "./gridironContact.ts";
import { simGames } from "./testGames.ts";

// The same game twice: as today's live field stages it, and on the NFL's own
// time (see nflTime.ts).
let plain: FieldTimeline;
let timed: FieldTimeline;

beforeAll(async () => {
	const [game] = await simGames([41]);
	const input = { events: game!.events, players: game!.roster, gid: 0 };
	plain = compileField(input);
	timed = compileField({ ...input, nfl: true });
}, 60_000);

const posAt = (play: Play, pid: number, t: number): Pt => {
	const { legs } = play.parts.find((p) => p.pid === pid)!;
	const l = legs.findLast((x) => x.t0 <= t) ?? legs[0]!;
	const u =
		l.t1 > l.t0 ? Math.min(1, Math.max(0, (t - l.t0) / (l.t1 - l.t0))) : 1;
	return {
		x: l.from.x + (l.to.x - l.from.x) * u,
		y: l.from.y + (l.to.y - l.from.y) * u,
	};
};
const fromScrimmage = (f: (now: Play, was: Play) => void) => {
	timed.plays.forEach((play, k) => {
		if (play.kind === "run" || play.kind === "pass") {
			f(play, plain.plays[k]!);
		}
	});
};
const median = (all: number[]) =>
	all.toSorted((a, b) => a - b)[all.length >> 1]!;
const holder = (play: Play) => {
	const s = play.ball.findLast((b) => b.t0 <= play.whistle);
	return s?.kind === "held" ? s.pid : undefined;
};

const thrownAt = (p: Play) =>
	p.kind === "pass"
		? p.ball.find(
				(b) => b.kind === "fly" && b.spiral === true && b.t0 > p.snap + 700,
			)?.t0
		: undefined;

describe("plays on the NFL's own time", () => {
	test("only when asked for", () => {
		assert.isTrue(plain.plays.every((p) => p.nfl === undefined));
		assert.isTrue(timed.plays.every((p) => p.nfl === true));
		assert.deepEqual(
			timed.plays.map((p) => [p.i, p.kind]),
			plain.plays.map((p) => [p.i, p.kind]),
		);
	});

	test("everybody on from where he was, at a man's speed", () => {
		timed.plays.forEach((play) => {
			for (const part of play.parts) {
				part.legs.forEach((l, k) => {
					const prev = part.legs[k - 1];
					if (prev) {
						assert.closeTo(l.t0, prev.t1, 1e-6, `${part.role} on ${play.i}`);
						if (!timed.cuts.includes(l.t0)) {
							assert.isBelow(
								dist(l.from, prev.to),
								1e-6,
								`${part.role} jumps on ${play.i}`,
							);
						}
					}
					const secs = (l.t1 - l.t0) / 1000;
					if (secs > 0.05) {
						assert.isAtMost(
							dist(l.from, l.to) / secs,
							36,
							`${part.role} in ${l.move} on ${play.i}`,
						);
					}
				});
			}
		});
	});

	test("they line up where the NFL's do, not on the one spot", () => {
		const spots = (tl: FieldTimeline, role: string) =>
			tl.plays
				.filter((p) => p.kind === "run" || p.kind === "pass")
				.flatMap((p) =>
					p.parts
						.filter((q) => q.role === role)
						.map((q) => Math.abs(posAt(p, q.pid, p.snap).x - p.losX)),
				)
				.toSorted((a, b) => a - b);
		// (Its corners 4 to 25 ft off the line, half of them inside 15; its
		// deep safety 24 to 51.)
		const corners = spots(timed, "CB");
		assert.isBelow(corners[Math.floor(corners.length * 0.1)]!, 7);
		assert.isAbove(corners[Math.floor(corners.length * 0.9)]!, 21);
		assert.closeTo(median(corners), 14.5, 4);
		const deep = spots(timed, "FS");
		assert.isAbove(deep[Math.floor(deep.length * 0.9)]!, 44);
		assert.closeTo(median(deep), 41, 4);
	});

	test("a corner is not on the receiver blocking him till a run is over", () => {
		// (The NFL's: a receiver 5.3 ft from the nearest defender three seconds
		// into a run, half the time. Ours were 3.0.)
		const near: number[] = [];
		for (const p of timed.plays) {
			const t = p.snap + 3000;
			if (p.kind !== "run" || p.whistle < t) {
				continue;
			}
			for (const q of p.parts) {
				if (["X", "Z", "SL", "SL2"].includes(q.role)) {
					const at = posAt(p, q.pid, t);
					near.push(
						Math.min(
							...p.parts
								.filter((o) => o.team !== q.team)
								.map((o) => dist(posAt(p, o.pid, t), at)),
						),
					);
				}
			}
		}
		assert.isAbove(median(near), 3.4);
	});

	test("a pass as the NFL's: out of the gun, the backers reading it, the line giving ground", () => {
		const passes = timed.plays.filter(
			(p) => p.kind === "pass" && p.whistle >= p.snap + 2500,
		);
		// (How far back from the line he is, `ms` after the snap.)
		const back = (p: Play, role: string, ms: number) =>
			p.parts
				.filter((q) => q.role === role)
				.map((q) => Math.abs(posAt(p, q.pid, p.snap + ms).x - p.losX));
		// (Four in five of theirs from the gun; the back and the two tight ends
		// the sim has on the field some of the time, so a few less of ours.)
		const gun = passes.filter((p) => back(p, "QB", 0)[0]! > 9);
		assert.isAbove(gun.length, passes.length * 0.6);
		// (A second in, half of theirs are still within 4 ft of where they were.)
		const went = passes.flatMap((p) =>
			p.parts
				.filter((q) => ["MIKE", "WILL"].includes(q.role))
				.map((q) =>
					dist(posAt(p, q.pid, p.snap), posAt(p, q.pid, p.snap + 1000)),
				),
		);
		assert.isBelow(median(went), 4);
		// (Two and a half in, their tackles 16.5 ft back - ours were 10.7.)
		const tackles = passes.flatMap((p) => back(p, "LT", 2500));
		assert.isAbove(median(tackles), 12);
		// (Three in, half of their safeties 12 ft further back than they lined
		// up - ours were 5.)
		const deep = timed.plays
			.filter((p) => p.kind === "pass" && p.whistle >= p.snap + 3000)
			.flatMap((p) =>
				p.parts
					.filter((q) => ["FS", "SS"].includes(q.role))
					.map((q) => [
						Math.abs(posAt(p, q.pid, p.snap).x - p.losX),
						Math.abs(posAt(p, q.pid, p.snap + 3000).x - p.losX),
					]),
			)
			.filter(([from]) => from! > 24)
			.map(([from, to]) => to! - from!);
		assert.isAbove(median(deep), 7);
	});

	test("the line lets go of each other soon after the throw", () => {
		// (Pairs within 3 ft: theirs down from 3 to 1 by 0.8 s after it. Ours
		// still had 4.)
		const locked = (ms: number) =>
			timed.plays.flatMap((p) => {
				const t = thrownAt(p);
				if (t === undefined || p.whistle < t + 1000) {
					return [];
				}
				const at = (roles: string[]) =>
					p.parts
						.filter((q) => roles.includes(q.role))
						.map((q) => posAt(p, q.pid, t + ms));
				const rush = at(["DE", "DT", "NT"]);
				return [
					at(["LT", "LG", "C", "RG", "RT"]).filter((b) =>
						rush.some((q) => dist(b, q) < 3),
					).length,
				];
			});
		assert.isAtLeast(median(locked(0)), 2);
		assert.isBelow(median(locked(1000)), median(locked(0)));
	});

	test("a run takes as long as a real one, a pass is thrown when a real one is", () => {
		const secs = (tl: FieldTimeline, kind: string) =>
			median(
				tl.plays
					.filter((p) => p.kind === kind)
					.map((p) => (p.whistle - p.snap) / 1000),
			);
		// (The NFL's 4.3 and 5.0; 2.9 and 4.1 as laid out.)
		assert.isAbove(secs(timed, "run"), secs(plain, "run") + 0.8);
		assert.isAbove(secs(timed, "pass"), secs(plain, "pass") + 0.4);
		const thrown = (tl: FieldTimeline) =>
			median(
				tl.plays.flatMap((p) => {
					const t = thrownAt(p);
					return t === undefined ? [] : [(t - p.snap) / 1000];
				}),
			);
		assert.closeTo(thrown(timed), 2.6, 0.35);
		assert.isAbove(thrown(timed), thrown(plain));
	});

	test("over where the sim has it over, with the man it has it with", () => {
		fromScrimmage((play, was) => {
			const pid = holder(play);
			assert.equal(pid, holder(was), `on ${play.i}`);
			if (pid !== undefined) {
				assert.closeTo(
					posAt(play, pid, play.whistle).x,
					posAt(was, pid, was.whistle).x,
					3,
					`on ${play.i}`,
				);
			}
		});
	});

	test("the ball goes from hands to hands", () => {
		fromScrimmage((play) => {
			play.ball.forEach((b, k) => {
				const a = play.ball[k - 1];
				if (a?.kind !== "held" || b.t0 > play.whistle || b.t0 <= play.snap) {
					return;
				}
				const at = posAt(play, a.pid, b.t0);
				if (b.kind === "held") {
					assert.isBelow(dist(at, posAt(play, b.pid, b.t0)), 9, `${play.i}`);
				} else if (b.kind === "fly") {
					assert.isBelow(dist(at, b.from), 4, `let go on ${play.i}`);
					const to = play.ball[k + 1];
					if (to?.kind === "held") {
						assert.isBelow(
							dist(posAt(play, to.pid, b.t1), b.to),
							5,
							`caught on ${play.i}`,
						);
					}
				}
			});
		});
	});

	test("what takes as long as it takes, still does", () => {
		const long = (tl: FieldTimeline, move: string) =>
			tl.plays.flatMap((p) =>
				p.kind === "run" || p.kind === "pass"
					? p.parts.flatMap((q) =>
							q.legs
								.filter((l) => l.move === move && l.t0 > p.snap && !l.span)
								.map((l) => l.t1 - l.t0),
						)
					: [],
			);
		for (const move of ["tackled", "dive", "getUp", "throwFollow"]) {
			assert.closeTo(
				median(long(timed, move)),
				median(long(plain, move)),
				median(long(plain, move)) * 0.1,
				move,
			);
		}
	});

	test("in a block, a foot down on the turf stays where it is", () => {
		const body = gridironBody(76, 305);
		let down = 0;
		for (const play of timed.plays
			.filter((p) => p.kind === "run")
			.slice(0, 6)) {
			const last = new Map<string, Pt>();
			for (let t = play.snap; t < play.whistle; t += 30) {
				const seen = new Set<string>();
				for (const st of momentAt(timed, t).players) {
					const { posed } = gridironState(st, body);
					if (!st.steps || st.from || !posed?.feetAt) {
						continue;
					}
					posed.feetAt.forEach((foot, i) => {
						if (!foot.down) {
							return;
						}
						const c = Math.cos(st.yaw);
						const s = Math.sin(st.yaw);
						const at = {
							x: st.x + foot.f * c + foot.s * s,
							y: st.y + foot.f * s - foot.s * c,
						};
						const key = `${st.id} ${i}`;
						seen.add(key);
						const was = last.get(key);
						if (was) {
							down++;
							assert.isBelow(dist(at, was), 0.35, `${st.id} on ${play.i}`);
						}
						last.set(key, at);
					});
				}
				for (const key of last.keys()) {
					if (!seen.has(key)) {
						last.delete(key);
					}
				}
			}
		}
		assert.isAbove(down, 500);
	});
});

describe("a loose ball in the new 3D", () => {
	let games: {
		was: FieldTimeline;
		now: FieldTimeline;
		picked: (play: Play) => Set<number>;
	}[];

	beforeAll(async () => {
		// (Seven fumbles a game: a league's own have hardly one in four. Each
		// game staged twice over: ten of them are too few to go by.)
		const sims = await simGames([301, 302], { fumbleFactor: 25 });
		const staged = [0, 5].flatMap((gid) => sims.map((g) => ({ g, gid })));
		games = staged.map(({ g, gid }) => {
			const input = { events: g.events, players: g.roster, gid };
			const now = compileField({ ...input, nfl: true });
			return {
				was: compileField(input),
				now,
				picked: (play: Play) => {
					const next = now.plays[now.plays.indexOf(play) + 1];
					return new Set(
						g.events
							.slice(play.i, next?.i)
							.filter((e) => e.type === "stat" && e.s === "defFmbRec")
							.map((e) => e.pid),
					);
				},
			};
		});
	}, 60_000);

	// When it comes out of a man's hands, and who has it next - who the sim
	// says picked it up.
	const spells = ({ now, picked }: (typeof games)[number]) =>
		now.plays.flatMap((play) =>
			play.kind === "run" || play.kind === "pass"
				? play.ball.flatMap((b, k) => {
						const has = play.ball.slice(k).find((x) => x.kind === "held");
						return b.kind === "fly" &&
							!b.spiral &&
							!b.down &&
							play.ball[k - 1]?.kind === "held" &&
							has?.kind === "held" &&
							picked(play).has(has.pid)
							? [{ play, t0: b.t0, t1: has.t0, pid: has.pid }]
							: [];
					})
				: [],
		);

	test("somebody has it as soon as an NFL man has", () => {
		const all = games.flatMap(spells);
		assert.isAbove(all.length, 5);
		// (The NFL's: 1.4 s, half of them between 0.9 and 1.8.)
		assert.closeTo(median(all.map((s) => (s.t1 - s.t0) / 1000)), 1.4, 0.5);
	});

	test("the same man has it as the sim says, and he is there", () => {
		for (const game of games) {
			const { was, now } = game;
			now.plays.forEach((play, k) => {
				assert.equal(holder(play), holder(was.plays[k]!), `on ${play.i}`);
			});
			for (const { play, t1, pid } of spells(game)) {
				const m = momentAt(now, t1 + 1);
				const man = m.players.find((q) => q.id === pid)!;
				assert.isBelow(dist(man, m.focus!), 5, `on ${play.i}`);
			}
		}
	});

	test("men go down after it instead of standing round it", () => {
		const all = games.flatMap(spells);
		const DOWN = ["smother", "smothered", "lunge", "pile", "dive", "fallOn"];
		const dove = all.filter(({ play, t0, t1 }) =>
			play.parts.some((p) =>
				p.legs.some(
					(l) => DOWN.includes(l.move) && l.t1 > t0 && l.t0 < t1 + 600,
				),
			),
		);
		assert.isAbove(dove.length, all.length / 2);
	});
});

describe("brought down by a man who has hold of him", () => {
	const held = () =>
		timed.plays.flatMap((play) =>
			play.parts.flatMap((p) => {
				const on = p.legs.filter((l) => l.on !== undefined);
				return on.length > 0 ? [{ play, p, on }] : [];
			}),
		);

	test("most tackles, for as long as the NFL's - none of it on the live field", () => {
		const all = held();
		const wrapped = new Set(all.map((h) => h.play));
		// (A man brought down with a kick back the same as any.)
		const scrimmage = (play: Play) =>
			play.kind === "run" || play.kind === "pass";
		for (const of of [scrimmage, (play: Play) => !scrimmage(play)]) {
			const falls = timed.plays.filter(
				(play) =>
					of(play) &&
					play.parts.some((p) =>
						p.legs.some(
							(l) =>
								(l.move === "tackled" || l.move === "tackledBack") &&
								Math.abs(l.t0 - play.whistle) < 1200,
						),
					),
			);
			assert.isAbove(falls.length, 0);
			assert.isAbove(
				falls.filter((play) => wrapped.has(play)).length,
				falls.length * 0.8,
			);
		}
		// (On him before the two of them go down.)
		const secs = all.map(({ on }) => {
			const goes = on.find((l) => l.move === "dive")!;
			return (goes.t0 - on[0]!.t0) / 1000;
		});
		assert.isAbove(secs.filter((x) => x > 0.1).length, all.length * 0.5);
		assert.isTrue(
			plain.plays.every((play) =>
				play.parts.every((p) => p.legs.every((l) => l.on === undefined)),
			),
		);
	});

	test("against him all the way down, and down when he is", () => {
		for (const { play, p, on } of held()) {
			const him = play.parts.find((q) => q.pid === on[0]!.on)!;
			const fall = him.legs.findLast(
				(l) => l.move === "tackled" || l.move === "tackledBack",
			)!;
			const goes = on.find((l) => l.move === "dive")!;
			// (In at him as he goes, his arms round him as he gets there.)
			if (goes === on[0]) {
				assert.isBelow(
					dist(goes.to, posAt(play, him.pid, goes.t1)),
					3.2,
					`${play.i}`,
				);
				continue;
			}
			assert.equal(goes.t0, fall.t0, `${play.i}`);
			assert.equal(goes.t1, fall.t1, `${play.i}`);
			for (let t = on[0]!.t0; t <= fall.t1; t += 50) {
				assert.isBelow(
					dist(posAt(play, p.pid, t), posAt(play, him.pid, t)),
					3.2,
					`${p.role} on ${play.i}`,
				);
			}
		}
	});

	test("two of them on him, not in each other", () => {
		for (const { play, p, on } of held()) {
			for (const o of held()) {
				if (o.play !== play || o.p === p || o.on[0]!.on !== on[0]!.on) {
					continue;
				}
				const t = on.find((l) => l.move === "dive")!.t1;
				assert.isAbove(
					dist(posAt(play, p.pid, t), posAt(play, o.p.pid, t)),
					1.5,
					`on ${play.i}`,
				);
			}
		}
	});

	test("his arms round him", () => {
		const body = gridironBody(74, 225);
		let round = 0;
		const all = held();
		for (const { on } of all) {
			const goes = on.find((l) => l.move === "dive")!;
			const men = momentAt(timed, goes.t1 - 60).players.map((of) => {
				const st = gridironState(of, body);
				return { of, st: { ...st, posed: st.posed! }, body };
			});
			const me = lockedUp(men).find(
				(m) => m.of.on?.id === on[0]!.on && m.st.posed.holdOn,
			);
			round += me?.st.posed.holdOn?.R?.w === 1 ? 1 : 0;
		}
		assert.isAbove(round, all.length * 0.9);
	});
});
