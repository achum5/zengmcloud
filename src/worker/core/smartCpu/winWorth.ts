import { makeSeededRandom } from "../../../common/random.ts";
import { HOME_COURT_POINTS } from "../realisticFrontOffice/strength.ts";
import { winChance } from "./playThroughOdds.ts";

// WHAT ONE MORE REGULAR-SEASON WIN IS WORTH to each team, in what it plays
// for: the title, and a share of a run for each series won (`runWeight` of a
// champion's run). The rest of the season is played out many times against
// the field (as realisticFrontOffice/seasonSim.ts does), each team as strong
// as our read of it give or take what that read may miss; in each, the run
// every team can expect from the bracket it ends up in is worked out exactly,
// and again with a win more for each team in turn. A game's worth to a team
// is what winning it adds over losing it, on average: its own win more set
// against its opponent's - a game against the team it's racing for a seed
// counts about double, a win over a team out of it once; for a team whose
// place is settled, or that is out of it, about nothing.

export type WinWorthTeam = {
	tid: number;
	cid: number;
	// Points per game against an average team.
	strength: number;
	won: number;
	lost: number;
	gamesRemaining: number;
};

export type WinWorth = {
	// What winning a game against an average opponent is worth, in titles.
	win: number;
	// What winning a game against each team is worth (by tid).
	over: Map<number, number>;
	// What its season is worth now (the title and its run).
	season: number;
	// The chance it makes the playoffs.
	playoffs: number;
	// What a win more of its own does to the picks it holds in this season's
	// draft (titles, below 0 when it costs them): part of `win` and `over`.
	draft: number;
};

// The firsts of this season's draft a team holds, each by its own team and
// its worth from each place that team goes into the draft in, the worst
// first (draftStakes.ts).
export type WinWorthStake = { originalTid: number; worth: Float64Array };

// The chance of taking a best-of with chance p each game.
const bestOf = (need: number, p: number) => {
	// Sum over the losses (k) along the way: C(need - 1 + k, k) p^need q^k.
	const q = 1 - p;
	let term = p ** need;
	let total = term;
	for (let k = 1; k < need; k++) {
		term *= (q * (need - 1 + k)) / k;
		total += term;
	}
	return total;
};

// The bracket's slots, 1 v n, 2 v n-1, ..., laid out so the top seeds meet
// as late as possible (as seasonSim lays it out).
const bracketOrder = (size: number) => {
	const order = [0];
	while (order.length < size) {
		const n = order.length * 2;
		const next: number[] = [];
		for (const i of order) {
			next.push(i, n - 1 - i);
		}
		order.splice(0, order.length, ...next);
	}
	return order;
};

export const regularSeasonWinWorth = ({
	teams,
	numGamesPlayoffSeries,
	playIn,
	byConference,
	playoffScale,
	runWeight,
	doubt = 0,
	iterations,
	seed,
	draft,
}: {
	teams: readonly WinWorthTeam[];
	numGamesPlayoffSeries: readonly number[];
	playIn: boolean;
	byConference: boolean;
	playoffScale: number;
	runWeight: number;
	// How far each team's strength may be from `strength` (points a game).
	doubt?: number;
	iterations: number;
	seed: number;
	// By team: its stakes in the draft order, which a win moves.
	draft?: Map<number, readonly WinWorthStake[]>;
}): Map<number, WinWorth> => {
	const random = makeSeededRandom(seed);
	const n = teams.length;
	const numRounds = numGamesPlayoffSeries.length;
	const groups = byConference
		? [...new Set(teams.map((t) => t.cid))].sort((a, b) => a - b)
		: [0];
	const perGroup = Math.max(1, 2 ** numRounds / groups.length);
	const slots = bracketOrder(perGroup);

	// Each season played out, every team's strength as it turns out to be:
	// our read of it, give or take `doubt`.
	const strength = new Float64Array(n);
	const normal = () => {
		const u = 1 - random();
		return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * random());
	};

	// Series odds between two teams, i the better seed (home court for the
	// larger half), by round: worked out as they're needed, each season.
	const needs = numGamesPlayoffSeries.map((games) => Math.ceil(games / 2));
	const homeEdge = numGamesPlayoffSeries.map(
		(games, r) => HOME_COURT_POINTS * ((2 * needs[r]!) / games - 1),
	);
	const series = numGamesPlayoffSeries.map(() => new Float64Array(n * n));
	const seriesOdds = (r: number, i: number, j: number) => {
		const table = series[r]!;
		let p = table[i * n + j]!;
		if (Number.isNaN(p)) {
			p = bestOf(
				needs[r]!,
				winChance(strength[i]! - strength[j]! + homeEdge[r]!, playoffScale),
			);
			table[i * n + j] = p;
		}
		return p;
	};
	const single = (home: number, away: number) =>
		winChance(
			strength[home]! - strength[away]! + HOME_COURT_POINTS,
			playoffScale,
		);

	// Per team: its season's worth, what a win more for each team (i * n +
	// j: for j) changes in it, and its chance of making the playoffs, summed
	// over seasons.
	const sumV = new Float64Array(n);
	const sumUp = new Float64Array(n * n);
	const made = new Float64Array(n);

	const wins = new Float64Array(n);
	const tiebreak = new Float64Array(n);
	const value = new Float64Array(n);
	// A slot's chance of holding each team: lists of [team, chance].
	type Slot = { t: number[]; p: number[] };
	const groupOf = teams.map((t) => (byConference ? groups.indexOf(t.cid) : 0));

	// Each pair of slots in turn: who takes it, the better seed (fewer
	// wins ahead of it) at home. A series won adds its share of a run.
	const pairUp = (slotsNow: Slot[], roundIndex: number): Slot[] => {
		const r = Math.min(roundIndex, numRounds - 1);
		const share = runWeight / Math.max(1, numRounds);
		const out: Slot[] = [];
		for (let s = 0; s < slotsNow.length; s += 2) {
			const a = slotsNow[s]!;
			const b = slotsNow[s + 1];
			if (!b || b.t.length === 0) {
				out.push(a);
				continue;
			}
			if (a.t.length === 0) {
				out.push(b);
				continue;
			}
			const winners = new Map<number, number>();
			for (const [x, y] of [
				[a, b],
				[b, a],
			] as const) {
				for (let ix = 0; ix < x.t.length; ix++) {
					const i = x.t[ix]!;
					let take = 0;
					for (let iy = 0; iy < y.t.length; iy++) {
						const j = y.t[iy]!;
						const better =
							wins[i]! > wins[j]! ||
							(wins[i] === wins[j] && tiebreak[i]! > tiebreak[j]!);
						const p = better ? seriesOdds(r, i, j) : 1 - seriesOdds(r, j, i);
						take += y.p[iy]! * p;
					}
					const chance = x.p[ix]! * take;
					winners.set(i, (winners.get(i) ?? 0) + chance);
					value[i]! += share * chance;
				}
			}
			out.push({ t: [...winners.keys()], p: [...winners.values()] });
		}
		return out;
	};

	// The bracket a season's wins make: each team's run from it (`value`),
	// and its chance of a place in it, added to `madeTo`.
	const playBracket = (madeTo?: Float64Array) => {
		value.fill(0);
		const champions: Slot[] = [];
		for (let gi = 0; gi < groups.length; gi++) {
			const ranked: number[] = [];
			for (let i = 0; i < n; i++) {
				if (groupOf[i] === gi) {
					ranked.push(i);
				}
			}
			ranked.sort((a, b) => wins[b]! - wins[a]! || tiebreak[b]! - tiebreak[a]!);
			// The places, each a team or (the play-in's two) a chance of each.
			const places: Slot[] = ranked
				.slice(0, perGroup)
				.map((i) => ({ t: [i], p: [1] }));
			if (playIn && perGroup >= 2 && ranked.length >= perGroup + 2) {
				const [s7, s8, s9, s10] = ranked.slice(perGroup - 2, perGroup + 2) as [
					number,
					number,
					number,
					number,
				];
				const p78 = single(s7, s8);
				const p910 = single(s9, s10);
				// The 7-8 game's winner takes the first place; its loser hosts the
				// 9-10 game's winner for the second.
				places[perGroup - 2] = { t: [s7, s8], p: [p78, 1 - p78] };
				const last = new Map<number, number>();
				for (const [loser, pl] of [
					[s8, p78],
					[s7, 1 - p78],
				] as const) {
					for (const [winner, pw] of [
						[s9, p910],
						[s10, 1 - p910],
					] as const) {
						const pLoser = single(loser, winner);
						last.set(loser, (last.get(loser) ?? 0) + pl * pw * pLoser);
						last.set(winner, (last.get(winner) ?? 0) + pl * pw * (1 - pLoser));
					}
				}
				places[perGroup - 1] = { t: [...last.keys()], p: [...last.values()] };
			}
			if (madeTo) {
				for (const place of places) {
					for (let k = 0; k < place.t.length; k++) {
						madeTo[place.t[k]!]! += place.p[k]!;
					}
				}
			}
			let round: Slot[] = slots.map((s) => places[s] ?? { t: [], p: [] });
			let r = 0;
			while (round.length > 1) {
				round = pairUp(round, r);
				r += 1;
			}
			champions.push(round[0]!);
		}
		// Group champions meet.
		let finals = champions;
		let r = Math.log2(perGroup);
		while (finals.length > 1) {
			finals = pairUp(finals, r);
			r += 1;
		}
		const champion = finals[0]!;
		for (let k = 0; k < champion.t.length; k++) {
			value[champion.t[k]!]! += champion.p[k]!;
		}
	};

	// THE DRAFT. The order teams go into it, the worst record first, and
	// each team's stakes in it then: its picks by where their teams go in.
	const indexOf = new Map(teams.map((t, i) => [t.tid, i]));
	const stakes: { holder: number; of: number; worth: Float64Array }[] = [];
	for (const [tid, list] of draft ?? []) {
		const holder = indexOf.get(tid);
		if (holder === undefined) {
			continue;
		}
		for (const stake of list) {
			const of = indexOf.get(stake.originalTid);
			if (of !== undefined && stake.worth.length === n) {
				stakes.push({ holder, of, worth: stake.worth });
			}
		}
	}
	const order = Array.from({ length: n }, (_, i) => i);
	const slotOf = new Int32Array(n);
	const draftNow = (out: Float64Array) => {
		out.fill(0);
		if (stakes.length === 0) {
			return;
		}
		order.sort((a, b) => wins[a]! - wins[b]! || tiebreak[a]! - tiebreak[b]!);
		for (let k = 0; k < n; k++) {
			slotOf[order[k]!] = k;
		}
		for (const stake of stakes) {
			out[stake.holder]! += stake.worth[slotOf[stake.of]!]!;
		}
	};
	const draftBase = new Float64Array(n);
	const draftUp = new Float64Array(n);
	const sumD = new Float64Array(stakes.length > 0 ? n * n : 0);

	// The teams with games left, who can win one more.
	const playing = teams
		.map((t, i) => (t.gamesRemaining > 0 ? i : -1))
		.filter((i) => i >= 0);
	const base = new Float64Array(n);
	const expected = new Float64Array(n);
	const spread = new Float64Array(n);
	for (let it = 0; it < iterations; it++) {
		for (let i = 0; i < n; i++) {
			strength[i] = teams[i]!.strength + doubt * normal();
		}
		for (const table of series) {
			table.fill(Number.NaN);
		}
		// The games left, against the field, home and away in turn: the wins
		// each team can expect and their spread, a win drawn around them.
		expected.fill(0);
		spread.fill(0);
		for (let i = 0; i < n; i++) {
			for (let j = i + 1; j < n; j++) {
				const d = strength[i]! - strength[j]!;
				const home = winChance(d + HOME_COURT_POINTS);
				const away = winChance(d - HOME_COURT_POINTS);
				const p = (home + away) / 2;
				const v = (home * (1 - home) + away * (1 - away)) / 2;
				expected[i]! += p;
				expected[j]! += 1 - p;
				spread[i]! += v;
				spread[j]! += v;
			}
		}
		for (let i = 0; i < n; i++) {
			const t = teams[i]!;
			const games = t.gamesRemaining;
			const mean = (games * expected[i]!) / (n - 1);
			const sd = Math.sqrt((games * spread[i]!) / (n - 1));
			wins[i] =
				t.won + Math.min(games, Math.max(0, Math.round(mean + sd * normal())));
			tiebreak[i] = random();
		}
		playBracket(made);
		base.set(value);
		draftNow(draftBase);
		for (let i = 0; i < n; i++) {
			sumV[i]! += value[i]!;
		}
		// The same season with a win more for each team in turn.
		for (const j of playing) {
			wins[j]! += 1;
			playBracket();
			for (let i = 0; i < n; i++) {
				sumUp[i * n + j]! += value[i]! - base[i]!;
			}
			if (stakes.length > 0) {
				draftNow(draftUp);
				for (let i = 0; i < n; i++) {
					sumD[i * n + j]! += draftUp[i]! - draftBase[i]!;
				}
			}
			wins[j]! -= 1;
		}
	}

	const out = new Map<number, WinWorth>();
	for (let i = 0; i < n; i++) {
		const own = sumUp[i * n + i]! / iterations;
		const ownDraft = sumD.length > 0 ? sumD[i * n + i]! / iterations : 0;
		const over = new Map<number, number>();
		let total = 0;
		for (let j = 0; j < n; j++) {
			if (j !== i) {
				// The title and the run as before, never below nothing (the
				// noise of the seasons played out); the draft's part as it is.
				const worth =
					teams[i]!.gamesRemaining > 0 && teams[j]!.gamesRemaining > 0
						? Math.max(0, own - sumUp[i * n + j]! / iterations) +
							(sumD.length > 0 ? ownDraft - sumD[i * n + j]! / iterations : 0)
						: 0;
				over.set(teams[j]!.tid, worth);
				total += worth;
			}
		}
		out.set(teams[i]!.tid, {
			win: total / Math.max(1, n - 1),
			over,
			season: sumV[i]! / iterations,
			playoffs: made[i]! / iterations,
			draft: ownDraft,
		});
	}
	return out;
};
