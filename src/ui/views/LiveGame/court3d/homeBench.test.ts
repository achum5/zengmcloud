import { assert, describe, test } from "vitest";
import {
	ARENA_BOWLS,
	arenaBowlKey,
	COLLEGE_BOWLS,
	homeBenchLeft,
} from "./bowlData.ts";
import { courtsideFor, courtsideSeats } from "./arena.ts";
import { arenaSpecFor } from "./arenaSpec.ts";
import { chairsFor } from "./benchChairs.ts";
import { compileCourtPart } from "./director.ts";
import {
	attacks,
	benchEnd,
	COURT_H,
	COURT_W,
	endX,
	seatSpot,
	type Side,
	withEnds,
	withEndsAt,
} from "./geometry.ts";
import { chairsOf } from "./benchRing.ts";
import { evalPlayer, shownAt } from "./evaluate.ts";
import { homeLeftOf } from "./neutralSite.ts";
import { inSecondHalf, mergeCourt, partsOf, type Staged } from "./parts.ts";
import { benchStates } from "./scene.ts";
import { fakeGame, stepped } from "./testGame.ts";

// THE HOME TEAM AT ITS OWN BENCH (see geometry.ts, bowlData.ts homeBench):
// the left one as seen on TV in one building, the right one in another - and
// the baskets with them.

describe("3D: the home team's bench", () => {
	test("each building's own", () => {
		const of = (abbrev: string, region: string) =>
			homeBenchLeft(arenaBowlKey({ abbrev, region }, 2026));
		assert.isTrue(of("BOS", "Boston"));
		assert.isTrue(of("LAL", "Los Angeles"));
		assert.isFalse(of("CHI", "Chicago"));
		assert.isFalse(of("MIA", "Miami"));
		const right = (all: Record<string, { homeBench: string }>) =>
			Object.keys(all)
				.filter((key) => all[key]!.homeBench === "right")
				.toSorted();
		assert.deepEqual(right(ARENA_BOWLS), [
			"arco",
			"arco89",
			"arco92",
			"charlotteColiseum",
			"chicago",
			"compaq99",
			"forum",
			"forum68",
			"forum85",
			"keyArena",
			"keyArena96",
			"memorialColiseum",
			"memorialColiseum90",
			"memphis",
			"miami",
			"milwaukee",
			"minnesota",
			"oaklandColiseum",
			"oaklandColiseum94",
			"oklahomacity",
			"omni",
			"omni85",
			"omni96",
			"orlando",
			"palace",
			"palace00",
			"palace15",
			"palace16",
			"palace89",
			"reunion",
			"reunion92",
			"reunion94",
			"sacramento",
			"seattleColiseum",
			"seattleColiseum86",
			"summit",
			"summit87",
		]);
		// (A school's own copy of a building, as the building.)
		assert.isTrue(homeBenchLeft("cameron|https://example.com/x.bin"));
		assert.isFalse(homeBenchLeft("college1|paint:LEX"));
		assert.isAbove(right(COLLEGE_BOWLS).length, 5);
		// A game's, off its box score - and none in a team's own gym.
		const boston = { tid: 1, abbrev: "BOS", region: "Boston" };
		assert.deepEqual(homeLeftOf(boston, { season: 2026 }), { homeLeft: true });
		assert.deepEqual(homeLeftOf(boston, { season: 2026, practiceGym: {} }), {});
	});

	test("the bench's own end, the visitors in front of theirs", () => {
		for (const left of [false, true]) {
			for (const second of [false, true]) {
				withEnds(left, second, () => {
					assert.strictEqual(benchEnd(1), left ? 0 : 1);
					// (Each at its own bench's basket in the first half, defending it
					// in the second.)
					for (const t of [0, 1] as const) {
						assert.strictEqual(attacks(t) === benchEnd(t), !second);
					}
				});
			}
		}
	});

	test("the staff in the row behind each bench its own team's", () => {
		const cs = arenaSpecFor(undefined).courtside;
		const spots = (left: boolean) =>
			withEnds(left, false, () =>
				courtsideSeats(cs).seats.filter((s) => s.staff !== undefined),
			);
		for (const left of [false, true]) {
			for (const second of [false, true]) {
				withEnds(left, second, () => {
					const staff = courtsideSeats(cs).seats.filter(
						(s) => s.staff !== undefined,
					);
					assert.lengthOf(staff, 20);
					for (const s of staff) {
						assert.strictEqual(
							s.at.x < COURT_W / 2,
							seatSpot(s.staff!, 0).x < COURT_W / 2,
						);
					}
				});
			}
		}
		// (In the same chairs whoever's they are, clear of the coolers.)
		assert.deepEqual(
			spots(true).map((s) => s.at),
			spots(false).map((s) => s.at),
		);
		const coolers = (left: boolean) =>
			withEnds(left, false, () =>
				courtsideFor(undefined, undefined, arenaSpecFor(undefined))
					.props.filter((p) => p.kind === "cooler")
					.map((p) => p.at),
			);
		assert.deepEqual(coolers(true), coolers(false));
	});

	test("in the team's own colors, in a building of each kind", () => {
		const team = (abbrev: string, region: string, color: string) => ({
			abbrev,
			region,
			colors: [color, "#ffffff", "#000000"] as [string, string, string],
		});
		const lakers = team("LAL", "Los Angeles", "#fdb927");
		const homes = [
			team("BOS", "Boston", "#007a33"),
			team("CHI", "Chicago", "#ce1141"),
		];
		for (const home of homes) {
			const left = homeBenchLeft(arenaBowlKey(home, 2026));
			const spec = arenaSpecFor(home);
			withEnds(left, false, () => {
				const { seats } = courtsideSeats(spec.courtside);
				const { fans } = courtsideFor(home, lakers, spec);
				let staff = 0;
				for (const fan of fans) {
					const seat = seats.find(
						(s) =>
							s.at === fan.at || (s.at.x === fan.at.x && s.at.y === fan.at.y),
					)!;
					if (seat.staff === undefined) {
						continue;
					}
					staff++;
					const atLeft = fan.at.x < COURT_W / 2;
					assert.strictEqual(fan.home, atLeft === left);
					const worn = JSON.stringify(fan.who.colors);
					const theirs = fan.home ? lakers : home;
					assert.notInclude(worn, theirs.colors[0]);
				}
				assert.strictEqual(staff, 20);
			});
		}
	});

	test("staged at the left: seats, shots and halftime", () => {
		const { events, players } = fakeGame("home bench", 50);
		const input = {
			events,
			players,
			gid: 7,
			step: stepped,
			homeLeft: true as const,
		};
		const parts = partsOf(events);
		// (The second half's first piece.)
		const half = parts.findIndex(
			(p, k) => k > 0 && inSecondHalf(events, p.from),
		);
		let all: Staged | undefined;
		for (const [k, part] of parts.entries()) {
			const tl = compileCourtPart(input, part, k === parts.length - 1);
			tl.staging = 1;
			assert.isTrue(tl.homeLeft);
			assert.strictEqual(tl.switchedFrom !== undefined, k >= half);
			all = all ? mergeCourt(all, tl) : tl;
		}
		const tl = all!;
		assert.isTrue(tl.homeLeft);

		// Every shot at the rim its team attacks: the home team's the left one
		// in the first half, the right one after it.
		const shots = { first: 0, second: 0 };
		for (const s of tl.ball) {
			if (s.kind !== "fly" || !("pid" in s.from) || "pid" in s.to) {
				continue;
			}
			const to = s.to as { x: number; y: number; z?: number };
			const end = ([0, 1] as const).find(
				(k) => Math.abs(to.x - endX(k)) < 3 && Math.abs(to.y - COURT_H / 2) < 3,
			);
			const team = tl.tracks.get(s.from.pid)?.team;
			if ((to.z ?? 0) < 8 || end === undefined || team === undefined) {
				continue;
			}
			const second = tl.switchedFrom !== undefined && s.t0 >= tl.switchedFrom;
			const want: Side = (team === 1) === second ? 1 : 0;
			assert.strictEqual(end, want, `shot at ${s.t0} by ${team}`);
			shots[second ? "second" : "first"]++;
		}
		assert.isAbove(shots.first, 10);
		assert.isAbove(shots.second, 10);

		// Every man off the floor to a chair on his own team's bench.
		let sat = 0;
		withEndsAt(tl, 0, () => {
			const chairs = chairsFor(tl, players, new Set());
			for (const p of players) {
				for (let t = 0; t < tl.end; t += 60_000) {
					const k = chairs.at(p.pid, t);
					if (k === undefined || evalPlayer(tl, p.pid, t).shown) {
						continue;
					}
					const { x } = seatSpot(p.team, k);
					assert.strictEqual(x < COURT_W / 2, p.team === 1);
					sat++;
				}
			}
		});
		assert.isAbove(sat, 20);
		// (And where each comes off the floor to: his own bench's side.)
		for (const sd of tl.sitDowns ?? []) {
			const st = withEndsAt(tl, sd.t, () => evalPlayer(tl, sd.pid, sd.t));
			const team = tl.tracks.get(sd.pid)!.team;
			assert.strictEqual(st.x < COURT_W / 2, team === 1, `${sd.pid} ${sd.t}`);
		}

		// And every huddle at the huddling team's own bench, all it takes there
		// with it: the five's chairs carried out, and those round them.
		const huddles = (tl.huddles ?? []).filter((h) => h.t0 > h.called);
		assert.isAtLeast(huddles.length, 4);
		for (const h of huddles) {
			const t = (h.t0 + h.t1) / 2;
			withEndsAt(tl, t, () => {
				const frame = { tl, roster: players, now: t, moment: { t } };
				const chairs = chairsFor(tl, players, new Set());
				const on = new Set(
					players
						.filter((p) => shownAt(tl, p.pid, t) && p.team === h.team)
						.map((p) => p.pid),
				);
				const xs = [
					...h.seats.map((s) => s.at.x),
					...[...on].map((pid) => evalPlayer(tl, pid, t).x),
					...benchStates(frame, on)
						.filter((b) => b.st.team === h.team)
						.map((b) => b.st.x),
					...chairsOf(frame, h, chairs, t).map((c) => c.x),
				];
				assert.isAtLeast(xs.length, 15);
				for (const x of xs) {
					assert.strictEqual(x < COURT_W / 2, h.team === 1, `huddle ${t}`);
				}
			});
		}
	});
});
