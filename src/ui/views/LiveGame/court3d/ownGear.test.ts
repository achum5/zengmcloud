import { assert, describe, test } from "vitest";
import type { Hurt } from "../../../../common/hurtGear.ts";
import {
	cleanPlayerGear,
	type PlayerGear,
	type TeamGear,
} from "../../../../common/playerGear.ts";
import { type Gear, gearFor, hemFor, kitsFor } from "./figure.ts";
import { wholeGear } from "./ownGear.ts";

const colors: [string, string, string] = ["#1d3461", "#f28c28", "#c4ced4"];
const PIDS = Array.from({ length: 400 }, (_, i) => i * 13 + 1);
const SEASONS = [1965, 1975, 1986, 1997, 2003, 2010, 2016, 2021, 2027];

// (One white and another are the same.)
const plain = (gear: Gear) =>
	JSON.parse(
		JSON.stringify(gear).replaceAll(/#f4f4f4|#ffffff/g, "#f4f1ea"),
	) as Gear;

const same = (
	{
		picks,
		real,
		realShoe,
		gear: teamGear,
	}: {
		picks?: PlayerGear;
		real?: PlayerGear;
		realShoe?: string;
		gear?: TeamGear;
	},
	seasons = SEASONS,
) => {
	const dress = { colors, ...(teamGear ? { gear: teamGear } : {}) };
	const kits = kitsFor(dress, dress);
	for (const season of seasons) {
		for (const pid of PIDS) {
			const about = { colors, season, age: 27, real, realShoe };
			const whole = wholeGear(pid, kits, { ...about, picks });
			assert.deepStrictEqual(cleanPlayerGear(whole), whole);
			for (const [i, kit] of kits.entries()) {
				const road = i === 0;
				assert.deepStrictEqual(
					plain(gearFor(pid, kit, { ...about, road, picks: whole })),
					plain(gearFor(pid, kit, { ...about, road, picks })),
					`${pid} in ${season}, ${road ? "road" : "home"}`,
				);
			}
			assert.strictEqual(
				hemFor(pid, { season, real, picks: whole }),
				hemFor(pid, { season, real, picks }),
			);
		}
	}
};

describe("wholeGear", () => {
	test("saved, he looks just as he did", () => {
		same({});
	});
	test("with a few pieces picked, or the real man's", () => {
		same({ picks: { wrist: null, sleeve: { arm: "both", length: "full" } } });
		same({ picks: { hand: "L", cut: "low", tee: "team1" } });
		same({
			picks: { shoe: { color: "black", sole: "white", stripe: "team2" } },
		});
		same({
			real: {
				hand: "L",
				shorts: "short",
				goggles: true,
				knee: { legs: "R", color: "white" },
				sleeve: null,
			},
		});
		same({ realShoe: "https://example.com/shoe.png" });
	});
	test("on a team with gear of its own", () => {
		const shoe = { color: "team1", sole: "white", stripe: "team2" } as const;
		same({ gear: { home: { gear: "team2", shoe }, road: { sock: "black" } } });
		same({ gear: { home: { shoe }, road: { shoe } } });
	});

	test("it stays from season to season, whoever's he is", () => {
		const [road, home] = kitsFor({ colors }, { colors });
		for (const pid of PIDS) {
			const whole = wholeGear(pid, [road, home], { colors, season: 2021 });
			const on = (season: number) => {
				const { sleeve, tights, wrist, knee, shoe, cut } = gearFor(pid, home, {
					colors,
					season,
					picks: whole,
					real: { sleeve: { arm: "both", length: "full" } },
				});
				return [sleeve?.arms, tights?.legs, wrist, knee?.legs, shoe, cut];
			};
			for (const season of [2022, 2026, 2030]) {
				assert.deepStrictEqual(on(season)[0], on(2021)[0]);
				assert.deepStrictEqual(on(season)[1], on(2021)[1]);
				assert.strictEqual(!on(season)[2], !on(2021)[2]);
				assert.deepStrictEqual(on(season).slice(3), on(2021).slice(3));
			}
		}
	});

	test("a new injury adds to it, what was picked wins", () => {
		const home = kitsFor({ colors }, { colors })[1];
		const hurt: Hurt[] = [{ part: "knee", n: 0, games: 40, ago: 0 }];
		const about = { colors, season: 2027, hurt };
		assert.isDefined(
			gearFor(5, home, { ...about, picks: { whole: true } }).knee,
		);
		assert.isUndefined(
			gearFor(5, home, { ...about, picks: { whole: true, knee: null } }).knee,
		);
		assert.strictEqual(
			gearFor(5, home, {
				...about,
				picks: { whole: true, knee: { legs: "RL", style: "brace" } },
			}).knee!.style,
			"brace",
		);
		// (None over tights.)
		assert.isUndefined(
			gearFor(5, home, {
				...about,
				picks: { whole: true, tights: { legs: "RL" } },
			}).knee,
		);
	});
});
