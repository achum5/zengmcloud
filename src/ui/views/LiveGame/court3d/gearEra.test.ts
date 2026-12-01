import { assert, describe, test } from "vitest";
import { gearFor, kitsFor } from "./figure.ts";
import {
	GEAR_NOW,
	gearHabit,
	gearShare,
	gearWorn,
	oneLegShare,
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
				const g1960 = gearFor(pid, kit, colors, undefined, undefined, 1960);
				assert.isUndefined(g1960.sleeve);
				assert.isUndefined(g1960.tights);
				assert.isUndefined(g1960.wrist);
				const g1985 = gearFor(pid, kit, colors, undefined, undefined, 1985);
				assert.isUndefined(g1985.sleeve);
				assert.isUndefined(g1985.tights);
				// (White socks until the nineties.)
				assert.strictEqual(g1985.sock, "#f1f1f1");
				const g2000 = gearFor(pid, kit, colors, undefined, undefined, 2000);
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
			const of = (pid: number) =>
				gearFor(pid, home, colors, undefined, undefined, season);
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
			gearFor(77, road, colors, undefined, undefined, 2012),
			gearFor(77, road, colors, undefined, undefined, 2012),
		);
	});

	test("a team's gear is one color since 2013-14, each man's his own before", () => {
		const seen = (season: number, kit: typeof home) => {
			const gear = new Set<string>();
			const socks = new Set<string>();
			for (let pid = 0; pid < 400; pid++) {
				const g = gearFor(pid, kit, colors, undefined, undefined, season);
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

	test("shoes: white or black till any color was let in", () => {
		const shoes = (season: number) =>
			new Set(
				Array.from(
					{ length: 400 },
					(_, pid) =>
						gearFor(pid, home, colors, undefined, undefined, season).shoe,
				),
			);
		// Canvas: the whole team's the same.
		assert.strictEqual(shoes(1968).size, 1);
		// White, black, the team's color.
		assert.isAtMost(shoes(1995).size, 3);
		assert.isAtMost(shoes(2012).size, 3);
		assert.isAbove(shoes(2024).size, 6);
	});
});
