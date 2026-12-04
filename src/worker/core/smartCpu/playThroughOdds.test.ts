import { assert, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import {
	DMAX,
	type HurtPlayer,
	injuryLengths,
	playoffRunValue,
	regularSeasonWins,
	reinjuryTable,
	type SeriesAhead,
	seriesChance,
	winChance,
} from "./playThroughOdds.ts";
import { regularSeasonWinWorth } from "./winWorth.ts";

const sum = (xs: ArrayLike<number>) =>
	Array.from(xs).reduce((a, b) => a + b, 0);

const table = [
	{ frequency: 3, games: 2 },
	{ frequency: 2, games: 6 },
	{ frequency: 1, games: 20 },
];
const reinjury = reinjuryTable(injuryLengths(table));

// A starter: worth 6 points healthy, less each day he has left, hurt again
// one game in 20 while he plays through it.
const starter: HurtPlayer = {
	gain: [6, 5, 4, 2.5, 1, -0.5, -1, -2, -3, -4, -5],
	hazard: [0, ...new Array(10).fill(0.05)],
};

const draw = (random: () => number, row: ArrayLike<number>) => {
	let u = random();
	for (let i = 0; i < row.length; i++) {
		u -= row[i]!;
		if (u < 0) {
			return i;
		}
	}
	return row.length - 1;
};

test("injury lengths: a chance of each, summing to one, about the table's games on average", () => {
	const one = injuryLengths([{ frequency: 1, games: 4 }]);
	assert.closeTo(sum(one), 1, 1e-12);
	assert.strictEqual(one[0], 0);
	assert.strictEqual(one[8], 0);
	let mean = 0;
	for (let k = 0; k <= DMAX; k++) {
		mean += k * one[k]!;
	}
	assert.closeTo(mean, 4, 0.05);
	for (const row of reinjury) {
		assert.closeTo(sum(row), 1, 1e-12);
	}
	// Hurt again with 5 days left, he never has fewer.
	assert.closeTo(sum(reinjury[5]!.slice(0, 5)), 0, 1e-12);
});

test("series chances", () => {
	assert.closeTo(
		seriesChance(4, 0, 0, () => 0.5),
		0.5,
		1e-12,
	);
	assert.closeTo(
		seriesChance(4, 3, 0, () => 0.5),
		15 / 16,
		1e-12,
	);
	assert.strictEqual(
		seriesChance(4, 1, 4, () => 0.9),
		0,
	);
});

test("regular season: healthy from the day he's back, never hurt again", () => {
	const margins = [2, -3, 0, 5, -1, 1];
	const player: HurtPlayer = { ...starter, hazard: new Array(11).fill(0) };
	const sitOut = regularSeasonWins({
		days: 3,
		limit: 0,
		player,
		reinjury,
		margins,
	});
	// Out the first three, then healthy.
	const expected = margins
		.map((m, i) => winChance(i < 3 ? m : m + 6))
		.reduce((a, b) => a + b, 0);
	assert.closeTo(sitOut.wins, expected, 1e-12);
	assert.closeTo(sitOut.dist[0]!, 1, 1e-12);
	const playsThrough = regularSeasonWins({
		days: 3,
		limit: 3,
		player,
		reinjury,
		margins,
	});
	const gains = [2.5, 4, 5, 6, 6, 6];
	assert.closeTo(
		playsThrough.wins,
		margins.map((m, i) => winChance(m + gains[i]!)).reduce((a, b) => a + b),
		1e-12,
	);
});

test("regular season: the exact sum matches playing it out", () => {
	const margins = Array.from({ length: 30 }, (_, i) => ((i * 7) % 11) - 5);
	const exact = regularSeasonWins({
		days: 4,
		limit: 4,
		player: starter,
		reinjury,
		margins,
	});
	const random = makeSeededRandom(5);
	const runs = 60_000;
	let wins = 0;
	for (let it = 0; it < runs; it++) {
		let d = 4;
		for (const m of margins) {
			const plays = d === 0 || d <= 4;
			let gain = plays ? starter.gain[Math.min(d, 10)]! : 0;
			let next = d > 0 ? d - 1 : 0;
			if (plays && d > 0 && random() < starter.hazard[d]!) {
				gain *= 0.5;
				const d2 = draw(random, reinjury[d]!);
				next = d2 > 0 ? d2 - 1 : 0;
			}
			wins += random() < winChance(m + gain) ? 1 : 0;
			d = next;
		}
	}
	assert.closeTo(wins / runs, exact.wins, 0.03);
});

test("playoffs: the exact run matches playing it out", () => {
	const p = (gain: number) => winChance(1 + gain, 1.3);
	const series: SeriesAhead[] = [
		{ need: 4, won: 1, lost: 2, winChance: (_k, g) => p(g), worth: 0.25 },
		{ need: 4, won: 0, lost: 0, winChance: (_k, g) => p(g - 3), worth: 1.25 },
	];
	const limit = 3;
	const exact = playoffRunValue({
		limit,
		player: starter,
		reinjury,
		series,
	});
	for (const days of [0, 2, 3, 6]) {
		const random = makeSeededRandom(11 + days);
		const runs = 60_000;
		let total = 0;
		for (let it = 0; it < runs; it++) {
			let d = days;
			let value = 0;
			for (const [s, sr] of series.entries()) {
				let won = sr.won;
				let lost = sr.lost;
				while (won < sr.need && lost < sr.need) {
					const plays = d === 0 || d <= limit;
					let gain = plays ? starter.gain[Math.min(d, 10)]! : 0;
					let next = d > 0 ? d - 1 : 0;
					if (plays && d > 0 && random() < starter.hazard[d]!) {
						gain *= 0.5;
						const d2 = draw(random, reinjury[d]!);
						next = d2 > 0 ? d2 - 1 : 0;
					}
					if (random() < sr.winChance(won + lost, gain)) {
						won += 1;
					} else {
						lost += 1;
					}
					d = next;
				}
				if (lost >= sr.need) {
					break;
				}
				value += sr.worth;
				// A day off between series.
				if (s < series.length - 1) {
					d = Math.max(0, d - 1);
				}
			}
			total += value;
		}
		assert.closeTo(total / runs, exact[days]!, 0.01, `days ${days}`);
	}
});

test("a win is worth nothing to a team whose place is settled, something to one on the bubble", () => {
	const teams = Array.from({ length: 8 }, (_, i) => ({
		tid: i,
		cid: 0,
		strength: 4 - i,
		won: i === 0 ? 70 : 40 - i,
		lost: i === 0 ? 0 : 30 + i,
		gamesRemaining: i === 0 ? 0 : 12,
	}));
	const worth = regularSeasonWinWorth({
		teams,
		numGamesPlayoffSeries: [7, 7],
		playIn: false,
		byConference: false,
		playoffScale: 1.3,
		runWeight: 0.25,
		iterations: 2000,
		seed: 3,
	});
	// Done playing: no wins to gain.
	assert.strictEqual(worth.get(0)!.win, 0);
	assert.closeTo(worth.get(0)!.playoffs, 1, 1e-9);
	// Fourth and fifth fight for the last place.
	const bubble = worth.get(4)!;
	assert.isAbove(bubble.playoffs, 0.05);
	assert.isBelow(bubble.playoffs, 0.95);
	assert.isAbove(bubble.win, 0.001);
	// Every title somewhere.
	let titles = 0;
	for (const w of worth.values()) {
		titles += w.season;
	}
	// The title (1) and three series won (0.125 each).
	assert.closeTo(titles, 1.375, 1e-6);
});

test("a game against the team racing it for a place is worth more than one against a team out of it", () => {
	// Two places left for teams 1-3; team 4 well out of it.
	const teams = [
		{ tid: 0, cid: 0, strength: 3, won: 60, lost: 10, gamesRemaining: 0 },
		{ tid: 1, cid: 0, strength: 0, won: 40, lost: 30, gamesRemaining: 6 },
		{ tid: 2, cid: 0, strength: 0, won: 40, lost: 30, gamesRemaining: 6 },
		{ tid: 3, cid: 0, strength: 0, won: 39, lost: 31, gamesRemaining: 6 },
		{ tid: 4, cid: 0, strength: -4, won: 20, lost: 50, gamesRemaining: 6 },
	];
	const worth = regularSeasonWinWorth({
		teams,
		numGamesPlayoffSeries: [7, 7],
		playIn: false,
		byConference: false,
		playoffScale: 1.3,
		runWeight: 0.25,
		iterations: 2000,
		seed: 7,
	});
	const third = worth.get(3)!;
	const overRival = third.over.get(2)!;
	const overOut = third.over.get(4)!;
	assert.isAbove(overOut, 0);
	assert.isAbove(overRival, 1.3 * overOut);
	// Nothing to gain against a team with no games left to lose.
	assert.strictEqual(third.over.get(0), 0);
	// Nor for the team out of it.
	assert.isBelow(worth.get(4)!.win, 0.1 * third.win);
});

test("a win costs a team out of it what its own pick loses, and a rival's pick held gains from the rival losing", () => {
	// Team 4 is out of it and holds its own first, worth more the worse it
	// finishes; team 0 holds team 3's.
	const teams = [
		{ tid: 0, cid: 0, strength: 3, won: 50, lost: 20, gamesRemaining: 6 },
		{ tid: 1, cid: 0, strength: 0, won: 40, lost: 30, gamesRemaining: 6 },
		{ tid: 2, cid: 0, strength: 0, won: 40, lost: 30, gamesRemaining: 6 },
		{ tid: 3, cid: 0, strength: -3, won: 25, lost: 45, gamesRemaining: 6 },
		{ tid: 4, cid: 0, strength: -4, won: 24, lost: 46, gamesRemaining: 6 },
	];
	const byPlace = Float64Array.from([0.05, 0.02, 0.01, 0, 0]);
	const args = {
		teams,
		numGamesPlayoffSeries: [7, 7],
		playIn: false,
		byConference: false,
		playoffScale: 1.3,
		runWeight: 0.25,
		iterations: 2000,
		seed: 11,
	};
	const without = regularSeasonWinWorth(args);
	const worth = regularSeasonWinWorth({
		...args,
		draft: new Map([
			[4, [{ originalTid: 4, worth: byPlace }]],
			[0, [{ originalTid: 3, worth: byPlace }]],
		]),
	});
	assert.strictEqual(without.get(4)!.draft, 0);
	assert.isBelow(worth.get(4)!.draft, 0);
	assert.isBelow(worth.get(4)!.win, 0);
	// Its game against team 3, racing it to the bottom, costs most.
	assert.isBelow(worth.get(4)!.over.get(3)!, worth.get(4)!.over.get(1)!);
	// Team 0 wants team 3 to lose: beating it is worth more than before.
	assert.isAbove(worth.get(0)!.over.get(3)!, without.get(0)!.over.get(3)!);
	// Teams with no stake are as they were.
	assert.closeTo(worth.get(1)!.win, without.get(1)!.win, 1e-12);
});
