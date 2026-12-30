import { assert, beforeAll, test } from "vitest";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { last } from "../../../common/utils.ts";
import { resetG } from "../../../test/helpers.ts";
import { player } from "../index.ts";
import ovr from "../player/ovr.ts";
import { IMPACT_RATINGS } from "./playerImpact.ts";
import {
	expectedRosterPoints,
	forwardWeight,
	getReplacement,
	guardWeight,
	PlayedAs,
	PlayedLine,
	playerLine,
	PlaysLike,
	pointsOfPlayed,
	positionCost,
	ROSTER_PLACES,
	rosterPoints,
	SLOT_MINUTES,
	strengthSettings,
	typicalSynergy,
	type StrengthPlayer,
	type ValueRatings,
} from "./strength.ts";
import { synergySkillCounts } from "../GameSim.basketball/synergy.ts";

let roster: StrengthPlayer[];
let build: ValueRatings;

// The same build moved up or down until it rates as this overall.
const at = (target: number): StrengthPlayer => {
	const shifted = (shift: number) => {
		const ratings = { ...build };
		for (const key of IMPACT_RATINGS) {
			ratings[key] = build[key] + shift;
		}
		ratings.ovr = ovr(ratings as any);
		return ratings;
	};
	let lo = -100;
	let hi = 100;
	for (let i = 0; i < 40; i++) {
		const mid = (lo + hi) / 2;
		if (shifted(mid).ovr < target) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	const ratings = shifted(hi);
	return { ...playerLine(ratings), valueNoPot: ratings.ovr };
};

beforeAll(() => {
	resetG();
	const realRandom = Math.random;
	Math.random = makeSeededRandom(7);
	try {
		build = last(
			player.generate(PLAYER.UNDRAFTED, 26, 2020, true, DEFAULT_LEVEL).ratings,
		) as unknown as ValueRatings;
		roster = Array.from({ length: 13 }, (_, i) => at(64 - 2 * i));
	} finally {
		Math.random = realRandom;
	}
});

test("a point of overall is worth more the better the player", () => {
	// As the sixth man of the same roster, pinned to that place.
	const sixth = (ovr: number) =>
		rosterPoints([
			...roster.slice(0, 5),
			{ ...at(ovr), valueNoPot: roster[5]!.valueNoPot },
			...roster.slice(6),
		]);
	const low = sixth(50) - sixth(45);
	const high = sixth(75) - sixth(70);
	assert.isAbove(low, 0);
	assert.isAbove(high, 2 * low);
});

test("the order the roster comes in does not matter", () => {
	const reversed = [...roster].reverse();
	assert.closeTo(rosterPoints(reversed), rosterPoints(roster), 1e-9);
});

test("a star upgrade at the top is worth a few points a game", () => {
	const base = rosterPoints(roster);
	const better = rosterPoints([at(74), ...roster.slice(1)]);
	assert.isAbove(better - base, 2);
	assert.isBelow(better - base, 7);
});

test("a starter counts for more than the end of the bench", () => {
	const base = rosterPoints(roster);
	const starter = rosterPoints([roster[0]!, at(66), ...roster.slice(2)]) - base;
	const bench = rosterPoints([...roster.slice(0, 12), at(44)]) - base;
	assert.isAbove(bench, 0);
	assert.isAbove(starter, 5 * bench);
});

test("a roster whose best players are all forwards loses to the same talent with guards", () => {
	// The same players, as one of the game's positions or another.
	const as = (p: StrengthPlayer, position: string) => ({
		...p,
		guard: guardWeight(position),
		forward: forwardWeight(position),
	});
	const forwards = roster.map((p) => as(p, "F"));
	const mixed = roster.map((p, i) =>
		as(p, ["PG", "SG", "F", "PF", "C"][i % 5]!),
	);
	// It plays its scrubs at guard: a few points a game.
	const gap = rosterPoints(mixed) - rosterPoints(forwards);
	assert.isAbove(gap, 2);
	assert.isBelow(gap, 8);
	// Guards to spare are no help.
	const guards = roster.map((p, i) => as(p, i % 2 === 0 ? "PG" : "G"));
	assert.isBelow(rosterPoints(guards), rosterPoints(mixed) + 1e-9);
	// A balanced roster pays nothing.
	assert.strictEqual(positionCost(5, 5), 0);
});

test("an empty place is filled for the minimum", () => {
	const short = roster.slice(0, 10);
	const filled = [
		...short,
		...Array.from({ length: ROSTER_PLACES - 10 }, () => getReplacement()),
	];
	assert.closeTo(rosterPoints(short), rosterPoints(filled), 1e-9);
});

test("a player we have all season counts in full", () => {
	const lines = roster.map((p) => ({ ...p, availability: 1 }));
	assert.closeTo(expectedRosterPoints(lines), rosterPoints(roster), 1e-9);
});

test("two picks read as the same player are two players", () => {
	// Two picks expected to land in the same place share one line.
	const line = { ...roster[0]!, availability: 0.8 };
	const rest = roster.slice(2).map((p) => ({ ...p, availability: 1 }));
	assert.closeTo(
		expectedRosterPoints([line, line, ...rest]),
		expectedRosterPoints([line, { ...line }, ...rest]),
		1e-9,
	);
});

test("a starter out for half the season costs half of him", () => {
	const full = rosterPoints(roster);
	const without = rosterPoints(roster.slice(1));
	const lines = roster.map((p, i) => ({
		...p,
		availability: i === 0 ? 0.5 : 1,
	}));
	assert.closeTo(
		expectedRosterPoints(lines),
		full - 0.5 * (full - without),
		1e-9,
	);
	assert.isAbove(full - without, 0);
});

test("a roster of players who may not be there is priced as it would play", () => {
	const realRandom = Math.random;
	Math.random = makeSeededRandom(11);
	try {
		// Varied players, so lineups and their synergy really differ.
		const varied = Array.from({ length: 22 }, () => {
			const ratings = last(
				player.generate(PLAYER.UNDRAFTED, 26, 2020, true, DEFAULT_LEVEL)
					.ratings,
			) as unknown as ValueRatings;
			return { ...playerLine(ratings), valueNoPot: ovr(ratings as any) };
		});
		// Ten we have; twelve who probably will not be there, as in a roster
		// several seasons out.
		const lines = varied.map((p, i) => ({
			...p,
			availability: i < 10 ? 1 : 0.02 + 0.03 * (i - 10),
		}));
		// The same draws for every roster, so a difference between two of them
		// is not lost in the noise of each.
		const simulate = (roster: typeof lines) => {
			const random = makeSeededRandom(3);
			const draws = 4000;
			let total = 0;
			for (let d = 0; d < draws; d++) {
				const there = new Set(lines.filter((p) => random() < p.availability));
				total += rosterPoints(roster.filter((p) => there.has(p)));
			}
			return total / draws;
		};
		assert.closeTo(expectedRosterPoints(lines), simulate(lines), 0.3);

		// What losing one we have is worth, as the long shots would cover.
		const without = lines.filter((_, i) => i !== 7);
		assert.closeTo(
			expectedRosterPoints(without) - expectedRosterPoints(lines),
			simulate(without) - simulate(lines),
			0.1,
		);
	} finally {
		Math.random = realRandom;
	}
});

test("a long shot moves a roster by no more than his chance of playing", () => {
	const realRandom = Math.random;
	Math.random = makeSeededRandom(5);
	try {
		const pool = Array.from({ length: 120 }, () => {
			const ratings = last(
				player.generate(PLAYER.UNDRAFTED, 26, 2020, true, DEFAULT_LEVEL)
					.ratings,
			) as unknown as ValueRatings;
			return { ...playerLine(ratings), valueNoPot: ovr(ratings as any) };
		});
		const random = makeSeededRandom(9);
		let worst = 0;
		for (let trial = 0; trial < 12; trial++) {
			// A roster seasons out: a few players we will surely have, and many
			// who may or may not be there - some of them long shots.
			const lines = [...pool]
				.sort(() => random() - 0.5)
				.slice(0, 22)
				.map((p, i) => ({
					...p,
					availability:
						i < 6
							? 0.97
							: i < 12
								? 0.02 + 0.06 * random()
								: 0.1 + 0.6 * random(),
				}));
			const draws = 2000;
			const there = Array.from({ length: draws }, () =>
				lines.map(() => random()),
			);
			const index = new Map(lines.map((p, i) => [p, i]));
			const simulate = (roster: typeof lines) => {
				let total = 0;
				for (const u of there) {
					total += rosterPoints(
						roster.filter((p) => u[index.get(p)!]! < p.availability),
					);
				}
				return total / draws;
			};
			const full = simulate(lines);
			for (let i = 6; i < 12; i++) {
				const without = lines.filter((_, j) => j !== i);
				const error =
					expectedRosterPoints(without) -
					expectedRosterPoints(lines) -
					(simulate(without) - full);
				worst = Math.max(worst, Math.abs(error));
			}
		}
		// Synergy once went to whoever was likeliest to fill each place, so a
		// player with a 5% chance of being there could move a roster by more
		// than a point when that changed hands.
		assert.isBelow(worst, 0.25);
	} finally {
		Math.random = realRandom;
	}
}, 30_000);

test("a player whose skills are not known yet brings those of his overall", () => {
	const skills = (ovr: number) =>
		synergySkillCounts([{ compositeRating: typicalSynergy(ovr) }]);
	const low = skills(43);
	const high = skills(60);
	for (const key of Object.keys(low) as (keyof typeof low)[]) {
		assert.isAbove(high[key], low[key]);
	}
	// At the minimum player's overall, the minimum player's skills.
	const replacement = synergySkillCounts([
		{ compositeRating: getReplacement().synergy },
	]);
	for (const key of Object.keys(low) as (keyof typeof low)[]) {
		assert.closeTo(low[key], replacement[key], 0.02);
	}
});

test("injuries yet to come cost a roster leaning on one star more than a deep one", () => {
	const lines = (players: StrengthPlayer[]) =>
		players.map((p) => ({ ...p, availability: 1 }));
	// A star and little behind him, against a deep roster about as good.
	const starred = [at(72), ...Array.from({ length: 12 }, (_, i) => at(50 - i))];
	let deepTop = 60;
	const deep = () =>
		Array.from({ length: 13 }, (_, i) => at(deepTop - Math.floor(i / 2)));
	while (rosterPoints(deep()) > rosterPoints(starred)) {
		deepTop -= 1;
	}
	const loss = (players: StrengthPlayer[]) =>
		expectedRosterPoints(lines(players)) -
		expectedRosterPoints(lines(players), 1 - 0.08);
	assert.isAbove(loss(starred), 0);
	assert.isAbove(loss(deep()), 0);
	assert.isAbove(loss(starred), loss(deep()));
	// Nothing is lost when everyone is there.
	assert.closeTo(
		expectedRosterPoints(lines(starred), 1),
		rosterPoints(starred),
		1e-9,
	);
});

test("injuries by minutes cost a star with little behind him more than the same share for everyone", () => {
	const lines = (players: StrengthPlayer[]) =>
		players.map((p) => ({ ...p, availability: 1 }));
	const starred = [at(72), ...Array.from({ length: 12 }, (_, i) => at(50 - i))];
	// A place-by-place factor the same everywhere is the flat factor.
	assert.closeTo(
		expectedRosterPoints(
			lines(starred),
			Array.from({ length: ROSTER_PLACES }, () => 0.92),
		),
		expectedRosterPoints(lines(starred), 0.92),
		1e-9,
	);
	const byMinutes = SLOT_MINUTES.map((m) => 1 - 0.14 * m);
	const full = expectedRosterPoints(lines(starred));
	assert.isAbove(
		full - expectedRosterPoints(lines(starred), byMinutes),
		full - expectedRosterPoints(lines(starred), 0.92),
	);
});

test("by age, injuries yet to come cost an old roster more than a young one as good", () => {
	const lines = (players: StrengthPlayer[], age: number) =>
		players.map((p) => ({ ...p, availability: 1, age }));
	const byAge = (p: { age?: number }) =>
		1 - 0.08 * 1.038 ** ((p.age ?? 26) - 26);
	const loss = (age: number) =>
		expectedRosterPoints(lines(roster, age)) -
		expectedRosterPoints(lines(roster, age), byAge);
	assert.isAbove(loss(32), loss(26));
	assert.isAbove(loss(26), loss(21));
	// At 26, the same as everyone 8%.
	assert.closeTo(
		expectedRosterPoints(lines(roster, 26), byAge),
		expectedRosterPoints(lines(roster, 26), 0.92),
		1e-9,
	);
});

test("a roster in parts, and one played before, has the points of its players", () => {
	const random = makeSeededRandom(5);
	const line = () => {
		const p = {
			...at(35 + 40 * random()),
			availability: random() < 0.5 ? 1 : random(),
			age: 19 + Math.floor(18 * random()),
		};
		return { p, played: new PlayedLine(new PlaysLike(p), p.availability) };
	};
	const older = (p: { age?: number }) => 1 - 0.01 * ((p.age ?? 26) - 18);
	for (let n = 0; n < 40; n++) {
		// Players, some of them as two halves, and places with nobody.
		const flat: ReturnType<typeof line>["p"][] = [];
		const part = (size: number) =>
			Array.from({ length: size }, () => {
				const kind = random();
				const one = kind < 0.9 ? line() : undefined;
				const two = kind < 0.4 ? line() : undefined;
				for (const x of [one, two]) {
					if (x) {
						flat.push(x.p);
					}
				}
				return new PlayedAs(one?.played, two?.played);
			});
		const parts = [part(9), part(2), part(6)] as const;
		const played = (factor: number | typeof older, id: number) =>
			pointsOfPlayed(parts[0], 9, parts[1], parts[2], factor, id);
		const points = expectedRosterPoints(flat);
		assert.strictEqual(played(1, 1), points);
		assert.strictEqual(played(1, 1), points);
		assert.strictEqual(played(older, 2), expectedRosterPoints(flat, older));
		// What was worked out under other settings isn't taken for it.
		const { positions } = strengthSettings;
		strengthSettings.positions = !positions;
		try {
			assert.strictEqual(played(1, 1), expectedRosterPoints(flat));
		} finally {
			strengthSettings.positions = positions;
		}
		assert.strictEqual(played(1, 1), points);
	}
});
