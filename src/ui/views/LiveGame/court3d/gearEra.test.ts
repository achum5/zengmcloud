import { assert, describe, test } from "vitest";
import type { Hurt } from "../../../../common/hurtGear.ts";
import type { PlayerGear } from "../../../../common/playerGear.ts";
import { gearFor, kitsFor } from "./figure.ts";
import {
	GEAR_NOW,
	SOCK_TOP,
	gearHabit,
	gearShare,
	gearWorn,
	headbandWorn,
	kneeAge,
	nearestSock,
	oneLegShare,
	shoeCutFor,
	shoeCutWorn,
} from "./gearEra.ts";

const colors: [string, string, string] = ["#0b3d91", "#f2a900", "#ffffff"];
const [road, home] = kitsFor({ colors }, { colors });
const N = 3000;
const share = (has: (pid: number) => boolean) => {
	let n = 0;
	for (let pid = 0; pid < N; pid++) {
		if (has(pid)) {
			n += 1;
		}
	}
	return n / N;
};

describe("gear by season", () => {
	test("nothing is worn before anybody wore it", () => {
		for (let pid = 0; pid < 500; pid++) {
			for (const kit of [road, home]) {
				const g1960 = gearFor(pid, kit, { colors, season: 1960 });
				assert.isUndefined(g1960.sleeve);
				assert.isUndefined(g1960.tights);
				assert.isUndefined(g1960.wrist);
				const g1985 = gearFor(pid, kit, { colors, season: 1985 });
				assert.isUndefined(g1985.sleeve);
				assert.isUndefined(g1985.tights);
				// (White socks until the nineties.)
				assert.strictEqual(g1985.sock, "#f1f1f1");
				const g2000 = gearFor(pid, kit, { colors, season: 2000 });
				assert.isUndefined(g2000.sleeve);
				assert.isUndefined(g2000.tights);
			}
		}
		assert.isFalse(gearWorn("sleeve", 1995));
		assert.isTrue(gearWorn("sleeve", 2003));
		assert.isFalse(gearWorn("tights", 1999));
		assert.isTrue(gearWorn("knee", 1950));
		assert.isFalse(gearWorn("wrist", 1960));
	});

	test("each piece is as common as it was", () => {
		for (const season of [1975, 1996, 2006, 2014, 2020, GEAR_NOW]) {
			const of = (pid: number) => gearFor(pid, home, { colors, season });
			const near = (got: number, want: number, what: string) => {
				assert.isBelow(Math.abs(got - want), 0.03, `${what} in ${season}`);
			};
			near(
				share((pid) => !!of(pid).sleeve),
				gearShare("sleeve", season),
				"sleeves",
			);
			near(
				share((pid) => !!of(pid).tights),
				gearShare("tights", season),
				"tights",
			);
			near(
				share((pid) => !!of(pid).wrist),
				gearShare("wrist", season),
				"wristbands",
			);
		}
		// Today's, as counted: tights on nearly half, most down both legs.
		const now = (pid: number) => gearFor(pid, home).tights;
		const tights = share((pid) => !!now(pid));
		const one = share((pid) => {
			const t = now(pid);
			return !!t && t.legs !== "RL";
		});
		assert.isAbove(tights, 0.42);
		assert.isBelow(Math.abs(one / tights - oneLegShare(undefined)), 0.05);
		// No pad on a knee the tights cover.
		for (let pid = 0; pid < N; pid++) {
			const g = gearFor(pid, home);
			if (g.knee && g.tights) {
				assert.notStrictEqual(g.tights.legs, "RL");
				assert.notStrictEqual(g.knee.legs, g.tights.legs);
			}
		}
	});

	test("he keeps his gear from one season to the next, mostly", () => {
		let same = 0;
		let changed = 0;
		for (let pid = 0; pid < N; pid++) {
			const a = gearHabit(pid, "wrist", 2010);
			const b = gearHabit(pid, "wrist", 2011);
			if (a === b) {
				same += 1;
			} else {
				changed += 1;
			}
		}
		assert.isAbove(same / N, 0.85);
		assert.isAbove(changed, 0);
		// The same every time asked.
		assert.deepEqual(
			gearFor(77, road, { colors, season: 2012 }),
			gearFor(77, road, { colors, season: 2012 }),
		);
	});

	test("a team's gear is one color since 2013-14, each man's his own before", () => {
		const seen = (season: number, kit: typeof home) => {
			const gear = new Set<string>();
			const socks = new Set<string>();
			for (let pid = 0; pid < 400; pid++) {
				const g = gearFor(pid, kit, { colors, season });
				socks.add(g.sock);
				for (const piece of [g.sleeve, g.tights, g.wrist]) {
					if (piece) {
						gear.add(piece.color);
					}
				}
			}
			return { gear, socks };
		};
		for (const season of [2014, 2019, GEAR_NOW]) {
			for (const kit of [road, home]) {
				const { gear, socks } = seen(season, kit);
				assert.strictEqual(gear.size, 1, `gear in ${season}`);
				assert.strictEqual(socks.size, 1, `socks in ${season}`);
			}
		}
		assert.isAbove(seen(2008, home).gear.size, 1);
		// Socks are the team's in any year.
		assert.strictEqual(seen(2008, road).socks.size, 1);
		assert.strictEqual(seen(1998, road).socks.size, 1);
	});

	test("socks as high as they were worn, striped in the seventies", () => {
		const tops = (season: number) => {
			const count = new Map<number, number>();
			let striped = 0;
			for (let pid = 0; pid < N; pid++) {
				const g = gearFor(pid, home, { colors, season });
				const top = g.sockTop ?? SOCK_TOP.crew;
				count.set(top, (count.get(top) ?? 0) + 1);
				// Nobody's pulled up over his tights.
				assert.isFalse(top === SOCK_TOP.long && !!g.tights);
				if (g.sockStripes) {
					striped += 1;
				}
			}
			return { count, striped };
		};
		// Tube socks to under the knee, a quarter of them pushed down.
		const then = tops(1975);
		assert.isAbove((then.count.get(SOCK_TOP.high) ?? 0) / N, 0.7);
		assert.isAbove((then.count.get(SOCK_TOP.mid) ?? 0) / N, 0.2);
		// A team's stripes are everybody's, or nobody's.
		assert.include([0, N], then.striped);
		// Low in the nineties, no stripes.
		const nineties = tops(1996);
		assert.strictEqual(nineties.count.size, 1);
		assert.isBelow([...nineties.count.keys()][0]!, SOCK_TOP.crew);
		assert.strictEqual(nineties.striped, 0);
		// Crew socks now, pulled up by about one in eight.
		const now = tops(GEAR_NOW);
		assert.isAbove((now.count.get(SOCK_TOP.crew) ?? 0) / N, 0.85);
		assert.isBelow(
			Math.abs((now.count.get(SOCK_TOP.long) ?? 0) / N - 0.12),
			0.02,
		);
		assert.strictEqual(now.striped, 0);
		// Most teams' socks were striped then.
		let teams = 0;
		for (let i = 0; i < 200; i++) {
			// (Dark colors: a team's own, whichever uniform it is in.)
			const hex = (n: number) => (n % 120).toString(16).padStart(2, "0");
			const c = `#${hex(i * 53)}${hex(i * 91 + 7)}${hex(i * 29 + 3)}`;
			const kit = kitsFor(
				{ colors: [c, "#ffffff", "#000000"] },
				{ colors: [c, "#ffffff", "#000000"] },
			)[1];
			if (gearFor(1, kit, { season: 1975 }).sockStripes) {
				teams += 1;
			}
		}
		assert.isBelow(Math.abs(teams / 200 - 0.65), 0.1);
	});

	test("the cut of the shoes: canvas, then high, then low", () => {
		const cuts = (season: number) => {
			const count = { canvas: 0, high: 0, mid: 0, low: 0 };
			for (let pid = 0; pid < N; pid++) {
				const g = gearFor(pid, home, { colors, season });
				count[g.cut ?? "mid"] += 1;
			}
			return count;
		};
		assert.strictEqual(cuts(1965).canvas, N);
		const eighties = cuts(1988);
		assert.strictEqual(eighties.canvas, 0);
		assert.isAbove(eighties.high / N, 0.75);
		const now = cuts(GEAR_NOW);
		assert.isAbove(now.low / N, 0.5);
		assert.isBelow(now.high / N, 0.12);
		assert.strictEqual(now.canvas, 0);
		assert.strictEqual(shoeCutFor(0.99, 1960), "canvas");
		assert.strictEqual(shoeCutFor(0.99, 2000), "mid");
		// Sock stripes picked: two of his color, three with a middle one that
		// shows; none, even in the tube-sock years.
		const two = gearFor(1, home, {
			colors,
			picks: { sockStripes: { n: 2, color: "team1" } },
		});
		assert.deepEqual(two.sockStripes, [colors[0], colors[0]]);
		const three = gearFor(1, home, {
			colors,
			picks: { sockStripes: { n: 3, color: "team1" } },
		}).sockStripes!;
		// (No color picked: the team's, showing on white socks.)
		assert.deepEqual(
			gearFor(1, home, {
				colors,
				picks: { sock: "white", sockStripes: { n: 2 } },
			}).sockStripes,
			[colors[0], colors[0]],
		);
		assert.strictEqual(three.length, 3);
		assert.strictEqual(three[0], colors[0]);
		assert.strictEqual(three[2], colors[0]);
		assert.notStrictEqual(three[1], colors[0]);
		for (let pid = 0; pid < 40; pid++) {
			assert.isUndefined(
				gearFor(pid, home, {
					colors,
					season: 1975,
					picks: { sockStripes: null },
				}).sockStripes,
			);
		}
		// Picked out of their time: canvas after the seventies, a low cut
		// before them, a mid one before the late seventies.
		assert.isTrue(shoeCutWorn("canvas", 1965));
		assert.isFalse(shoeCutWorn("canvas", 1985));
		assert.isFalse(shoeCutWorn("low", 1965));
		assert.isFalse(shoeCutWorn("mid", 1970));
		assert.isTrue(shoeCutWorn("mid", 2000));
		assert.isTrue(shoeCutWorn("low", GEAR_NOW));
		assert.isTrue(shoeCutWorn("high", GEAR_NOW));
		// Canvas picked on a man in leather: white or black canvas, and no
		// picture on them; leather picked on a man in canvas: a white sole.
		for (let pid = 0; pid < 40; pid++) {
			const canvas = gearFor(pid, home, {
				colors,
				season: GEAR_NOW,
				picks: { cut: "canvas" },
			});
			assert.strictEqual(canvas.cut, "canvas");
			assert.include(["#1b1b20", "#f4f4f4"], canvas.shoe);
			assert.strictEqual(canvas.sole, "#ece8dc");
			assert.isUndefined(canvas.shoeArt);
			const leather = gearFor(pid, home, {
				colors,
				season: 1965,
				picks: { cut: "high" },
			});
			assert.strictEqual(leather.cut, "high");
			assert.strictEqual(leather.sole, "#f4f1ea");
		}
		// Nobody in a T-shirt under his jersey in 2010; a few now.
		let tees = 0;
		for (let pid = 0; pid < N; pid++) {
			assert.isUndefined(gearFor(pid, home, { colors, season: 2010 }).tee);
			if (gearFor(pid, home).tee) {
				tees += 1;
			}
		}
		assert.isBelow(Math.abs(tees / N - 0.09), 0.02);
	});

	test("shoes: white or black till any color was let in", () => {
		const shoes = (season: number) =>
			new Set(
				Array.from(
					{ length: 400 },
					(_, pid) => gearFor(pid, home, { colors, season }).shoe,
				),
			);
		// Canvas: the whole team's the same.
		assert.strictEqual(shoes(1968).size, 1);
		// White, black, the team's color.
		assert.isAtMost(shoes(1995).size, 3);
		assert.isAtMost(shoes(2012).size, 3);
		assert.isAbove(shoes(2024).size, 6);
	});
	test("a second pair of shoes for the road", () => {
		const shoe = { color: "white", sole: "white", stripe: "black" } as const;
		const shoeRoad = {
			color: "black",
			sole: "team1",
			stripe: "white",
		} as const;
		const worn = (picks: PlayerGear | undefined, away: boolean) =>
			gearFor(1, away ? road : home, {
				colors,
				picks,
				season: 2027,
				road: away,
			});
		// Both picked: each where it is worn.
		assert.strictEqual(worn({ shoe, shoeRoad }, false).shoe, "#f4f1ea");
		assert.strictEqual(worn({ shoe, shoeRoad }, true).shoe, "#1b1b20");
		assert.strictEqual(worn({ shoe, shoeRoad }, true).sole, colors[0]);
		// One pair: worn everywhere.
		assert.strictEqual(worn({ shoe }, true).shoe, "#f4f1ea");
		// A road pair alone: his own shoes at home.
		assert.strictEqual(
			worn({ shoeRoad }, false).shoe,
			worn(undefined, false).shoe,
		);
		assert.strictEqual(worn({ shoeRoad }, true).shoe, "#1b1b20");
	});
	test("back from an injury in something for it", () => {
		const worn = (hurt: Hurt[], season = 2027, picks?: PlayerGear) =>
			share((pid) => {
				const g = gearFor(pid, home, { colors, season, hurt, picks });
				const own = gearFor(pid, home, { colors, season });
				return JSON.stringify(g) !== JSON.stringify(own);
			});
		// Playing through it: everybody with a bare leg to put it on.
		const knee: Hurt = { part: "knee", n: 3, games: 8, ago: 0 };
		for (let pid = 0; pid < 300; pid++) {
			const g = gearFor(pid, home, {
				colors,
				hurt: [{ ...knee, now: true }],
			});
			assert.isTrue(g.tights?.legs === "RL" || !!g.knee || !!g.tights);
			// A broken nose: a mask on all of them, this season only.
			const nose: Hurt = { part: "nose", n: 1, games: 6, ago: 0 };
			assert.include(
				["clear", "black"],
				gearFor(pid, home, { colors, hurt: [nose] }).mask,
			);
			assert.isUndefined(
				gearFor(pid, home, { colors, hurt: [{ ...nose, ago: 1 }] }).mask,
			);
		}
		// Back from it: some of them, more of them the longer it was.
		const short = worn([knee]);
		const long = worn([{ ...knee, games: 40 }]);
		assert.isAbove(short, 0.1);
		assert.isBelow(short, 0.5);
		assert.isAbove(long, short + 0.1);
		// The season after: only what kept him out a long time.
		assert.strictEqual(worn([{ ...knee, ago: 1 }]), 0);
		assert.isAbove(worn([{ ...knee, games: 111, ago: 1 }]), 0.2);
		assert.strictEqual(worn([{ ...knee, games: 111, ago: 2 }]), 0);
		// Tape round a wrist, in any year; no tights for a muscle before
		// there were tights.
		const wrist: Hurt = { part: "wrist", n: 2, games: 7, ago: 0, now: true };
		assert.strictEqual(
			gearFor(4, home, { colors, season: 1975, hurt: [wrist] }).wrist?.color,
			"#f4f1ea",
		);
		const thigh: Hurt = { part: "thigh", n: 2, games: 7, ago: 0, now: true };
		assert.isUndefined(
			gearFor(4, home, { colors, season: 1990, hurt: [thigh] }).tights,
		);
		assert.isDefined(gearFor(4, home, { colors, hurt: [thigh] }).tights);
		// Goggles for an eye: kept for good by a few.
		const eye: Hurt = { part: "eye", n: 0, games: 2, ago: 6 };
		const kept = share(
			(pid) => !!gearFor(pid, home, { colors, hurt: [eye] }).goggles,
		);
		assert.isBelow(Math.abs(kept - 0.2), 0.03);
		// A piece picked as none stays off.
		assert.isUndefined(
			gearFor(4, home, { colors, hurt: [wrist], picks: { wrist: null } }).wrist,
		); // Tape round fingers of a hand: the same ones every time, mostly two
		// side by side, the little finger's most.
		const hand: Hurt = { part: "hand", n: 1, games: 5, ago: 0, now: true };
		const taped = (pid: number) =>
			gearFor(pid, home, { colors, hurt: [hand] }).tape?.fingers;
		const ring = share((pid) => taped(pid) === 0b1100);
		for (let pid = 0; pid < 300; pid++) {
			const f = taped(pid)!;
			assert.isAbove(f, 0);
			assert.isBelow(f, 16);
			assert.strictEqual(
				gearFor(pid, home, { colors, picks: { tape: { hands: "L" } } }).tape
					?.fingers,
				f,
			);
		}
		// A sleeve on his upper arm alone.
		const upper = gearFor(4, home, {
			colors,
			picks: { sleeve: { arm: "both", length: "upper" } },
		}).sleeve;
		assert.isTrue(upper?.upper);
		assert.isFalse(upper?.elbow);
		// Picked: those, in that.
		assert.deepEqual(
			gearFor(4, home, {
				colors,
				picks: { tape: { hands: "L", fingers: 16, color: "black" } },
			}).tape,
			{ hands: "L", fingers: 16, color: "#1b1b20" },
		);
		assert.isAbove(ring, 0.3);
		assert.isBelow(ring, 0.5);
		// A sleeve on a calf only since there were any.
		const calf: Hurt = { part: "calf", n: 2, games: 30, ago: 0, now: true };
		assert.isUndefined(
			gearFor(4, home, {
				colors,
				season: 2005,
				hurt: [calf],
				picks: { tights: null },
			}).calf,
		);
	});
	test("a team's own gear, on everybody", () => {
		const gear = {
			home: {
				gear: "team2",
				sock: "black",
				shoe: { color: "team1", sole: "white", stripe: "team2" },
			},
		} as const;
		const [away, own] = kitsFor({ colors, gear }, { colors, gear });
		for (const season of [1998, GEAR_NOW]) {
			for (let pid = 0; pid < 300; pid++) {
				const g = gearFor(pid, own, { colors, season });
				assert.strictEqual(g.sock, "#1b1b20");
				assert.strictEqual(g.shoe, colors[0]);
				assert.strictEqual(g.accent, colors[1]);
				for (const piece of [g.sleeve, g.tights, g.wrist]) {
					assert.include([undefined, colors[1]], piece?.color);
				}
				// His own pick still wins.
				assert.strictEqual(
					gearFor(pid, own, { colors, season, picks: { sock: "white" } }).sock,
					"#f4f1ea",
				);
			}
		}
		// Nothing picked for the road: as ever.
		assert.deepEqual(away, kitsFor({ colors }, { colors })[0]);
	});
	test("a team's sock stripes, or none", () => {
		const striped = {
			home: { sockStripes: { n: 3, color: "team1" } },
		} as const;
		const [, own] = kitsFor({ colors }, { colors, gear: striped });
		for (const season of [1975, GEAR_NOW]) {
			for (let pid = 0; pid < 100; pid++) {
				const stripes = gearFor(pid, own, { colors, season }).sockStripes!;
				assert.strictEqual(stripes.length, 3);
				assert.strictEqual(stripes[0], colors[0]);
				// His own pick still wins.
				assert.isUndefined(
					gearFor(pid, own, { colors, season, picks: { sockStripes: null } })
						.sockStripes,
				);
			}
		}
		const plain = { home: { sockStripes: null } } as const;
		const [, bare] = kitsFor({ colors }, { colors, gear: plain });
		for (let pid = 0; pid < 100; pid++) {
			assert.isUndefined(
				gearFor(pid, bare, { colors, season: 1975 }).sockStripes,
			);
		}
	});
	test("what the real man wore: over his own, under a pick", () => {
		const real: PlayerGear = {
			sleeve: { arm: "shoot", length: "full", color: "team1" },
			tights: null,
			sockTop: "high",
			goggles: true,
			shoe: { color: "white", sole: "white", stripe: "team1" },
		};
		for (let pid = 0; pid < 100; pid++) {
			const g = gearFor(pid, home, { colors, real });
			assert.strictEqual(g.sleeve?.color, colors[0]);
			assert.isUndefined(g.tights);
			assert.strictEqual(g.sockTop, SOCK_TOP.high);
			assert.isTrue(g.goggles);
			assert.strictEqual(g.shoe, "#f4f1ea");
			// The rest his own.
			assert.deepEqual(g.wrist, gearFor(pid, home, { colors }).wrist);
			// A pick over it.
			const picked = gearFor(pid, home, {
				colors,
				real,
				picks: { sleeve: null, goggles: false, sockTop: "crew" },
			});
			assert.isUndefined(picked.sleeve);
			assert.isUndefined(picked.goggles);
			assert.isUndefined(picked.sockTop);
			assert.strictEqual(picked.shoe, "#f4f1ea");
		}
	});
	test("a piece picked with no color is in his team's gear color", () => {
		for (let pid = 0; pid < 200; pid++) {
			// (A season of one color for the whole team.)
			const own = gearFor(pid, home, { colors, season: 2020 });
			const picked = gearFor(pid, home, {
				colors,
				season: 2020,
				picks: {
					sleeve: { arm: "both", length: "full" },
					tights: { legs: "RL" },
					wrist: { arms: "RL", color: "team2" },
				},
			});
			const color = own.sleeve?.color ?? own.tights?.color ?? own.knee?.color;
			if (color) {
				assert.strictEqual(picked.sleeve?.color, color);
				assert.strictEqual(picked.tights?.color, color);
			}
			assert.strictEqual(picked.sleeve?.color, picked.tights?.color);
			assert.strictEqual(picked.wrist?.color, colors[1]);
		}
	});
	test("a made-up face's headband, by the season", () => {
		const worn = (season: number) => share((pid) => headbandWorn(pid, season));
		assert.strictEqual(worn(1962), 0);
		// (3 in a hundred of the league: 3 in 20 of the faces drawn with one.)
		assert.isBelow(Math.abs(worn(1985) - 0.15), 0.03);
		assert.strictEqual(worn(2002), 1);
		assert.strictEqual(worn(GEAR_NOW), 1);
		// A habit: mostly the same from one season to the next.
		let same = 0;
		for (let pid = 0; pid < N; pid++) {
			if (headbandWorn(pid, 1985) === headbandWorn(pid, 1986)) {
				same += 1;
			}
		}
		assert.isAbove(same / N, 0.9);
	});
	test("the height to pick nearest the socks he has on", () => {
		assert.strictEqual(nearestSock(undefined), "crew");
		for (const [height, top] of Object.entries(SOCK_TOP)) {
			assert.strictEqual(nearestSock(top), height);
		}
		assert.strictEqual(nearestSock(0.15), "mid");
	});

	test("a knee sleeve comes with the years", () => {
		const knees = (age?: number) =>
			share((pid) => !!gearFor(pid, home, { colors, season: 2027, age }).knee);
		const anybody = knees();
		assert.isBelow(knees(22), anybody);
		assert.strictEqual(knees(28), anybody);
		assert.isAbove(knees(34), anybody * 1.6);
		assert.strictEqual(knees(Number.NaN), anybody);
		// Once on, kept on as he gets older.
		for (let pid = 0; pid < 500; pid++) {
			if (gearFor(pid, home, { colors, season: 2027, age: 24 }).knee) {
				assert.isDefined(
					gearFor(pid, home, { colors, season: 2027, age: 33 }).knee,
				);
			}
		}
		// The league's own share about kept, made-up (two thirds young, an
		// eighth past thirty) or real (older).
		for (const [young, old] of [
			[0.64, 0.13],
			[0.55, 0.2],
		] as const) {
			const all =
				young * kneeAge(22) +
				(1 - young - old) * kneeAge(28) +
				old * kneeAge(34);
			assert.isBelow(Math.abs(all - 1), 0.07);
		}
	});
});
