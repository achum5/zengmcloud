import { normalCdf } from "../realisticFrontOffice/seasonSim.ts";
import { GAME_SIGMA } from "../realisticFrontOffice/seasonSim.ts";

// THE ARITHMETIC OF PLAYING HURT, for the smart CPU's Play Through Injuries
// (playThrough.ts): what a hurt player does for his team over the games
// ahead if he plays whenever he has `limit` classic days left or fewer - the
// better or worse he plays hurt, the chance he is hurt again in a game he
// plays, and the days that costs him - played out exactly, every way it can
// go: the regular season's games as wins expected, the playoffs series by
// series. No league state here, so it can be checked on its own.

// The most a limit can be: the slider's.
export const MAX_LIMIT = 10;

// Classic days followed. A player out longer than this is out for anything
// looked at here.
export const DMAX = 40;

// A hurt player, game by game: `gain[d]`, points a game the team is better
// with him than without at d classic days left (0: healthy) - less than
// nothing where he plays worse than the man who would take his minutes;
// `hazard[d]`, the chance he is hurt again in a game he plays at d days.
export type HurtPlayer = {
	gain: readonly number[];
	hazard: readonly number[];
};

// The chance of each count of days a player has left after he is hurt
// again with d left (writePlayerStats doInjury): a new injury from the
// league's table, and if it's shorter than what he had - or one time in
// three anyway - what he had and 1-10 more; otherwise the new one. Indexed
// [d][d'], d' capped at DMAX.
export type Reinjury = readonly Float64Array[];

// The chance of each length (classic days) of a new injury, from a table of
// injuries like the game's (frequency, games): each is round(u x games), u
// uniform in [0.25, 1.75] (player.injury, at an average health budget).
export const injuryLengths = (
	table: readonly { frequency: number; games: number }[],
) => {
	const pmf = new Float64Array(DMAX + 1);
	const total = table.reduce((sum, row) => sum + row.frequency, 0);
	if (total <= 0) {
		pmf[0] = 1;
		return pmf;
	}
	for (const { frequency, games } of table) {
		const weight = frequency / total;
		if (games <= 0) {
			pmf[0]! += weight;
			continue;
		}
		const lo = 0.25 * games;
		const hi = 1.75 * games;
		// round(u x games) = k for u x games in [k - 0.5, k + 0.5).
		for (let k = Math.max(0, Math.floor(lo)); k <= Math.ceil(hi); k++) {
			const from = Math.max(lo, k - 0.5);
			const to = Math.min(hi, k + 0.5);
			if (to > from) {
				pmf[Math.min(k, DMAX)]! += (weight * (to - from)) / (hi - lo);
			}
		}
	}
	return pmf;
};

const REAGGRAVATE_CHANCE = 0.33;
const REAGGRAVATE_MOST = 10;

export const reinjuryTable = (lengths: Float64Array): Reinjury => {
	const rows: Float64Array[] = [];
	for (let d = 0; d <= DMAX; d++) {
		const row = new Float64Array(DMAX + 1);
		let shorter = 0;
		for (let k = 0; k < d; k++) {
			shorter += lengths[k]!;
		}
		const aggravate = shorter + REAGGRAVATE_CHANCE * (1 - shorter);
		for (let j = 1; j <= REAGGRAVATE_MOST; j++) {
			row[Math.min(DMAX, d + j)]! += aggravate / REAGGRAVATE_MOST;
		}
		for (let k = d; k <= DMAX; k++) {
			row[k]! += (1 - REAGGRAVATE_CHANCE) * lengths[k]!;
		}
		rows.push(row);
	}
	return rows;
};

// A hurt player hurt again leaves the game partway through: on average half
// of it is still his.
const HURT_MIDGAME_SHARE = 0.5;

// Whether he plays at d days left (0: healthy, so always).
const plays = (d: number, limit: number) =>
	d === 0 || (d <= limit && d <= MAX_LIMIT);

// The chance of winning a game by margin `margin` (points, home court in
// it), a playoff game's spread `scale` times a regular season one's
// (outlookSettings.playoffScale).
export const winChance = (margin: number, scale = 1) =>
	normalCdf((scale * margin) / GAME_SIGMA);

// After a game: a classic day off what he has left.
const tick = (d: number, days = 1) => Math.max(0, d - days);

// REGULAR SEASON. His team's next games, each its margin without him
// (strength, the other team's, home court): the wins the team can expect in
// them with `limit` - each game's counted at its weight, what winning it is
// worth (1 if not given) - and the chance of each count of days he has left
// after the last (for the playoffs, when they come next).
export const regularSeasonWins = ({
	days,
	limit,
	player,
	reinjury,
	margins,
	weights,
	gaps,
}: {
	days: number;
	limit: number;
	player: HurtPlayer;
	reinjury: Reinjury;
	margins: readonly number[];
	weights?: readonly number[];
	// The classic days that go by after each game, before the next (or
	// after the last, before what's after them). 1 if not given: a pro team
	// plays about every classic day; a school every two or three.
	gaps?: readonly number[];
}) => {
	let dist = new Float64Array(DMAX + 1);
	dist[Math.min(DMAX, days)] = 1;
	let wins = 0;
	for (const [k, margin] of margins.entries()) {
		const weight = weights?.[k] ?? 1;
		const gap = gaps?.[k] ?? 1;
		const next = new Float64Array(DMAX + 1);
		for (let d = 0; d <= DMAX; d++) {
			const q = dist[d]!;
			if (q === 0) {
				continue;
			}
			if (!plays(d, limit)) {
				wins += weight * q * winChance(margin);
				next[tick(d, gap)]! += q;
				continue;
			}
			const gain = player.gain[d]!;
			if (d === 0) {
				wins += weight * q * winChance(margin + gain);
				next[0]! += q;
				continue;
			}
			const h = player.hazard[d]!;
			wins +=
				weight *
				q *
				((1 - h) * winChance(margin + gain) +
					h * winChance(margin + HURT_MIDGAME_SHARE * gain));
			next[tick(d, gap)]! += q * (1 - h);
			const row = reinjury[d]!;
			for (let d2 = 0; d2 <= DMAX; d2++) {
				const r = row[d2]!;
				if (r > 0) {
					next[tick(d2, gap)]! += q * h * r;
				}
			}
		}
		dist = next;
	}
	return { wins, dist };
};

// PLAYOFFS. One series of a team's run: the wins it takes, the wins each
// side has, and each game's chance of going the team's way by what he adds
// to its margin that night (a function, so a series against one of several
// possible opponents can average over them).
export type SeriesAhead = {
	need: number;
	// The losses that end it, if not `need` (a play-in game: one).
	lose?: number;
	won: number;
	lost: number;
	// Game k of the series (0 the first), his points that game.
	winChance: (k: number, gain: number) => number;
	// What taking the series adds: its share of a run, and with the last
	// series, the title.
	worth: number;
	// What is still to come if it's lost, by the days he has left then (a
	// college conference tournament: a school sure of an at-large bid goes
	// on to the national tournament anyway). Nothing if not given.
	ifOut?: Float64Array;
	// The classic days between it and the next series, beyond each game's
	// one (playoffRunValue's `between`, for this series: a college round's
	// days apart).
	between?: number;
};

// The value of a run from here, by the days he has left: the series in
// order, the current one first (`series[0]`), worth summed as they're won.
// Exact: every way each game and each injury can go, weighed by its chance.
// `out`: classic days that pass between one series and the next.
export const playoffRunValue = ({
	limit,
	player,
	reinjury,
	series,
	between = 1,
}: {
	limit: number;
	player: HurtPlayer;
	reinjury: Reinjury;
	series: readonly SeriesAhead[];
	between?: number;
}): Float64Array => {
	// After the last series: nothing more to win.
	let after: Float64Array = new Float64Array(DMAX + 1);
	for (let s = series.length - 1; s >= 0; s--) {
		const { need, won, lost, winChance: chance, worth } = series[s]!;
		const lose = series[s]!.lose ?? need;
		const outValue = series[s]!.ifOut ?? ZERO;
		// Taking it: its worth, then what's after, a few days on.
		const gap = series[s]!.between ?? between;
		const taken = new Float64Array(DMAX + 1);
		for (let d = 0; d <= DMAX; d++) {
			taken[d] = worth + after[Math.max(0, d - gap)]!;
		}
		// V[a][b] by days, from the end of the series back.
		const values = new Map<number, Float64Array>();
		const key = (a: number, b: number) => a * 64 + b;
		const at = (a: number, b: number): Float64Array => {
			if (a >= need) {
				return taken;
			}
			if (b >= lose) {
				return outValue;
			}
			return values.get(key(a, b))!;
		};
		for (let total = need + lose - 2; total >= won + lost; total--) {
			for (let a = Math.min(need - 1, total); a >= 0; a--) {
				const b = total - a;
				if (b < 0 || b >= lose || a < won || b < lost) {
					continue;
				}
				const k = a + b;
				const winV = at(a + 1, b);
				const loseV = at(a, b + 1);
				const v = new Float64Array(DMAX + 1);
				const outP = chance(k, 0);
				for (let d = 0; d <= DMAX; d++) {
					if (!plays(d, limit)) {
						const d1 = tick(d);
						v[d] = outP * winV[d1]! + (1 - outP) * loseV[d1]!;
						continue;
					}
					const gain = player.gain[d]!;
					const p = chance(k, gain);
					if (d === 0) {
						v[d] = p * winV[0]! + (1 - p) * loseV[0]!;
						continue;
					}
					const h = player.hazard[d]!;
					const d1 = tick(d);
					let value = (1 - h) * (p * winV[d1]! + (1 - p) * loseV[d1]!);
					if (h > 0) {
						const pHurt = chance(k, HURT_MIDGAME_SHARE * gain);
						const row = reinjury[d]!;
						let hurtWin = 0;
						let hurtLose = 0;
						for (let d2 = 0; d2 <= DMAX; d2++) {
							const r = row[d2]!;
							if (r > 0) {
								hurtWin += r * winV[tick(d2)]!;
								hurtLose += r * loseV[tick(d2)]!;
							}
						}
						value += h * (pHurt * hurtWin + (1 - pHurt) * hurtLose);
					}
					v[d] = value;
				}
				values.set(key(a, b), v);
			}
		}
		after = at(won, lost);
	}
	return after;
};

const ZERO = new Float64Array(DMAX + 1);

// The chance of taking a best-of series from (won, lost), game k going the
// team's way with chance p(k).
export const seriesChance = (
	need: number,
	won: number,
	lost: number,
	p: (k: number) => number,
): number => {
	if (won >= need) {
		return 1;
	}
	if (lost >= need) {
		return 0;
	}
	// Chance of each (a, b), spread forward.
	let row = new Map<number, number>([[won, 1]]);
	let total = 0;
	for (let k = won + lost; row.size > 0; k++) {
		const next = new Map<number, number>();
		for (const [a, q] of row) {
			const b = k - a;
			const pk = p(k);
			if (a + 1 >= need) {
				total += q * pk;
			} else {
				next.set(a + 1, (next.get(a + 1) ?? 0) + q * pk);
			}
			if (b + 1 < need) {
				next.set(a, (next.get(a) ?? 0) + q * (1 - pk));
			}
		}
		row = next;
	}
	return total;
};
