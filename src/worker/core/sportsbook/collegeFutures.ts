import { mulberry32 } from "../../../common/sportsbookOdds.ts";

// THE COLLEGE BOOK'S SEASON SIMULATION, as the pros' futures are one
// simulation of what's left (common/sportsbookFutures.ts), with college
// basketball's season in place of the NBA's: every regular season game still
// to play (early-season events included), each conference's regular season
// and its tournament (the bracket already made, or the one its standings
// would make), the national field picked as the committee picks it
// (collegeLevel/postseason.ts placeNational, passed in) and its bracket.
// One run feeds every board, so a national title price is never longer than
// the same school's Final Four price, and a win total knows the schedule.
//
// Strengths are the efficiency ratings' (collegeLevel/efficiency.ts): a
// game's margin is (AdjEM home - AdjEM away, the home edge both ways) times
// the game's tempo, the prediction the schedule's lines come from. Each run
// draws every school's true rating around its rating, as sure as its games
// played make it, and then each game's result around that.

export type CollegeFuturesTeam = {
	tid: number;
	cid: number;
	// Regular season record so far (overall and in conference play).
	won: number;
	lost: number;
	wonConf: number;
	lostConf: number;
	// Efficiency margin (per 100 possessions) and tempo.
	em: number;
	tempo: number;
	// How sure the ratings are of em (its SD, per 100 possessions).
	uncertainty: number;
};

export type CollegeFuturesGame = {
	home: number;
	away: number;
	neutral: boolean;
	conf: boolean;
};

// A bracket of single games: its first games (two tids each, -1 for nobody),
// each later round the winners of games 2i and 2i+1, and the games already
// played (`${round}-${game}` -> winner).
export type FuturesBracket = {
	first: [number, number][];
	decided: Map<string, number>;
	seeds: Map<number, number>;
	// Rounds played at the better seed's home.
	campusRounds: number;
};

export type ConfTourneyPlan =
	| { cid: number; kind: "done"; champion: number; topSeed?: number }
	| { cid: number; kind: "made"; bracket: FuturesBracket; topSeed?: number }
	| {
			cid: number;
			kind: "planned";
			// The first games' seeds (0 for nobody), in bracket order.
			order: number[];
			field: number;
			campusRounds: number;
	  };

export type NationalPlan =
	| { kind: "done"; champion: number; finalFour: number[] }
	| { kind: "made"; bracket: FuturesBracket }
	| {
			kind: "planned";
			// The field and where it goes, from the automatic bids and each
			// school's selection score (postseason.ts placeNational): the 64
			// places of the round of 64 in bracket order, each one school or
			// an opening game.
			place: (autoBids: number[], scores: Map<number, number>) => number[][];
	  };

export type CollegeFuturesInput = {
	teams: CollegeFuturesTeam[];
	// Regular season games still to play.
	schedule: CollegeFuturesGame[];
	// Early-season events still going: their schools and each one's games
	// left that aren't on the schedule yet.
	events: { tids: number[]; gamesLeft: Map<number, number> }[];
	confTourneys: ConfTourneyPlan[];
	national: NationalPlan;
	// Conferences whose regular season is over (their regular season
	// champion is known: topSeed of their tournament).
	avgTempo: number;
	homeEdge: number;
	gameSigma: number;
	iterations: number;
	seed: number;
	// Keep each run's season, school by school (`runs`).
	track?: boolean;
};

// Each run's season, school by school (school i of run it at
// it * teams + i): what the smart CPU reads a game's worth from
// (smartCpu/collegePlayThrough.ts).
export type CollegeFuturesRuns = {
	// The school's true rating in the run.
	trueEm: Float32Array;
	// Regular season conference wins.
	confWins: Uint8Array;
	// Took its conference's tournament.
	confChampion: Uint8Array;
	// In the national tournament's field, its games won there, and the title.
	field: Uint8Array;
	nationalWins: Uint8Array;
	title: Uint8Array;
};

export type CollegeFuturesResult = {
	title: Map<number, number>;
	finalFour: Map<number, number>;
	confTourney: Map<number, number>;
	confRegular: Map<number, number>;
	// Regular season wins, every run's.
	wins: Map<number, Uint8Array>;
	iterations: number;
	runs?: CollegeFuturesRuns;
};

const pct = (won: number, lost: number) =>
	won + lost > 0 ? won / (won + lost) : 0.5;

export const simulateCollegeFutures = (
	input: CollegeFuturesInput,
): CollegeFuturesResult => {
	const { teams, iterations } = input;
	const n = teams.length;
	const index = new Map(teams.map((t, i) => [t.tid, i]));
	const rand = mulberry32(input.seed);
	// Normal draws in pairs (both halves of Box-Muller): millions a board.
	let spare = 0;
	let hasSpare = false;
	const gauss = () => {
		if (hasSpare) {
			hasSpare = false;
			return spare;
		}
		const r = Math.sqrt(-2 * Math.log(Math.max(1e-12, 1 - rand())));
		const theta = 2 * Math.PI * rand();
		spare = r * Math.sin(theta);
		hasSpare = true;
		return r * Math.cos(theta);
	};

	const em = Float64Array.from(teams, (t) => t.em);
	const tempo = Float64Array.from(teams, (t) => t.tempo || input.avgTempo);
	const unc = Float64Array.from(teams, (t) => t.uncertainty);
	const trueEm = new Float64Array(n);

	// The schedule as indexes.
	const numGames = input.schedule.length;
	const gHome = new Int32Array(numGames);
	const gAway = new Int32Array(numGames);
	const gEdge = new Float64Array(numGames);
	const gConf = new Uint8Array(numGames);
	let kept = 0;
	for (const game of input.schedule) {
		const h = index.get(game.home);
		const a = index.get(game.away);
		if (h === undefined || a === undefined) {
			continue;
		}
		gHome[kept] = h;
		gAway[kept] = a;
		gEdge[kept] = game.neutral ? 0 : 2 * input.homeEdge;
		gConf[kept] = game.conf ? 1 : 0;
		kept += 1;
	}

	const byConf = new Map<number, number[]>();
	for (const [i, t] of teams.entries()) {
		byConf.getOrInsert(t.cid, []).push(i);
	}

	// One game: does the first team win? (edge: its home edge, both ways,
	// per 100.)
	const firstWins = (a: number, b: number, edge: number) => {
		const t = (tempo[a]! * tempo[b]!) / input.avgTempo / 100;
		const margin = (trueEm[a]! - trueEm[b]! + edge) * t;
		return margin + input.gameSigma * gauss() > 0;
	};

	const titleCount = new Float64Array(n);
	const ffCount = new Float64Array(n);
	const confTourneyCount = new Float64Array(n);
	const confRegCount = new Float64Array(n);
	const winsOut = teams.map(() => new Uint8Array(iterations));
	const runs: CollegeFuturesRuns | undefined = input.track
		? {
				trueEm: new Float32Array(n * iterations),
				confWins: new Uint8Array(n * iterations),
				confChampion: new Uint8Array(n * iterations),
				field: new Uint8Array(n * iterations),
				nationalWins: new Uint8Array(n * iterations),
				title: new Uint8Array(n * iterations),
			}
		: undefined;
	// This run's place in `runs`.
	let at = 0;
	const mark = (arr: Uint8Array, tid: number) => {
		const i = index.get(tid);
		if (i !== undefined) {
			arr[at + i]! += 1;
		}
	};

	const won = new Int32Array(n);
	const lost = new Int32Array(n);
	const wonConf = new Int32Array(n);
	const lostConf = new Int32Array(n);

	// A bracket played out from where it is (tids), its champion; `onFour`
	// is told the four schools left once two games remain.
	const runBracket = (
		bracket: {
			first: [number, number][];
			decided?: Map<string, number>;
			seeds?: Map<number, number>;
			campusRounds?: number;
		},
		onFour?: (tids: number[]) => void,
		// Told each game's winner (runs).
		onWin?: (tid: number) => void,
	) => {
		let entrants: number[] = [];
		let games = bracket.first;
		let round = 0;
		for (;;) {
			if (games.length === 2 && onFour) {
				onFour(games.flat().filter((tid) => tid >= 0));
			}
			const winners: number[] = [];
			for (const [i, [a, b]] of games.entries()) {
				if (a < 0 || b < 0) {
					winners.push(a < 0 ? b : a);
					continue;
				}
				const known = bracket.decided?.get(`${round}-${i}`);
				if (known !== undefined) {
					winners.push(known);
					onWin?.(known);
					continue;
				}
				const ia = index.get(a);
				const ib = index.get(b);
				if (ia === undefined || ib === undefined) {
					winners.push(ia === undefined ? b : a);
					continue;
				}
				let edge = 0;
				if (round < (bracket.campusRounds ?? 0)) {
					const sa = bracket.seeds?.get(a) ?? 99;
					const sb = bracket.seeds?.get(b) ?? 99;
					edge = sa <= sb ? 2 * input.homeEdge : -2 * input.homeEdge;
				}
				const winner = firstWins(ia, ib, edge) ? a : b;
				winners.push(winner);
				onWin?.(winner);
			}
			if (winners.length <= 1) {
				return winners[0] ?? -1;
			}
			entrants = winners;
			games = [];
			for (let i = 0; i + 1 < entrants.length; i += 2) {
				games.push([entrants[i]!, entrants[i + 1]!]);
			}
			if (entrants.length % 2 === 1) {
				games.push([entrants.at(-1)!, -1]);
			}
			round += 1;
		}
	};

	for (let it = 0; it < iterations; it++) {
		for (let i = 0; i < n; i++) {
			trueEm[i] = em[i]! + unc[i]! * gauss();
			won[i] = teams[i]!.won;
			lost[i] = teams[i]!.lost;
			wonConf[i] = teams[i]!.wonConf;
			lostConf[i] = teams[i]!.lostConf;
		}

		// The regular season.
		for (let k = 0; k < kept; k++) {
			const h = gHome[k]!;
			const a = gAway[k]!;
			const homeWins = firstWins(h, a, gEdge[k]!);
			const w = homeWins ? h : a;
			const l = homeWins ? a : h;
			won[w]! += 1;
			lost[l]! += 1;
			if (gConf[k]) {
				wonConf[w]! += 1;
				lostConf[l]! += 1;
			}
		}
		for (const event of input.events) {
			const members = event.tids
				.map((tid) => index.get(tid))
				.filter((i) => i !== undefined);
			for (const [tid, left] of event.gamesLeft) {
				const i = index.get(tid);
				if (i === undefined || members.length < 2) {
					continue;
				}
				for (let k = 0; k < left; k++) {
					let opp: number = i;
					while (opp === i) {
						opp = members[Math.floor(rand() * members.length)]!;
					}
					if (firstWins(i, opp, 0)) {
						won[i]! += 1;
					} else {
						lost[i]! += 1;
					}
				}
			}
		}
		for (let i = 0; i < n; i++) {
			winsOut[i]![it] = Math.min(255, won[i]!);
		}
		at = it * n;
		if (runs) {
			for (let i = 0; i < n; i++) {
				runs.trueEm[at + i] = trueEm[i]!;
				runs.confWins[at + i] = Math.min(255, wonConf[i]!);
			}
		}

		// Conference regular seasons (the tournament's seeds) and
		// tournaments.
		const autoBids: number[] = [];
		for (const plan of input.confTourneys) {
			const members = byConf.get(plan.cid) ?? [];
			if (plan.kind === "done" || plan.kind === "made") {
				if (plan.topSeed !== undefined) {
					const i = index.get(plan.topSeed);
					if (i !== undefined) {
						confRegCount[i]! += 1;
					}
				}
			}
			let champion: number;
			if (plan.kind === "done") {
				champion = plan.champion;
			} else if (plan.kind === "made") {
				champion = runBracket(plan.bracket);
			} else {
				const order = [...members].sort(
					(a, b) =>
						pct(wonConf[b]!, lostConf[b]!) - pct(wonConf[a]!, lostConf[a]!) ||
						pct(won[b]!, lost[b]!) - pct(won[a]!, lost[a]!) ||
						trueEm[b]! - trueEm[a]!,
				);
				if (order.length === 0) {
					continue;
				}
				confRegCount[order[0]!]! += 1;
				const seeds = new Map<number, number>();
				const tidOfSeed = (seed: number) =>
					seed >= 1 && seed <= plan.field ? teams[order[seed - 1]!]!.tid : -1;
				for (let s = 1; s <= Math.min(plan.field, order.length); s++) {
					seeds.set(teams[order[s - 1]!]!.tid, s);
				}
				const first: [number, number][] = [];
				for (let i = 0; i + 1 < plan.order.length; i += 2) {
					first.push([
						tidOfSeed(plan.order[i]!),
						tidOfSeed(plan.order[i + 1]!),
					]);
				}
				champion =
					order.length === 1
						? teams[order[0]!]!.tid
						: runBracket({ first, seeds, campusRounds: plan.campusRounds });
			}
			const ci = index.get(champion);
			if (ci !== undefined) {
				confTourneyCount[ci]! += 1;
				autoBids.push(champion);
				if (runs) {
					runs.confChampion[at + ci] = 1;
				}
			}
		}

		// The national tournament.
		const national = input.national;
		let champion: number;
		const onWin = runs
			? (tid: number) => mark(runs.nationalWins, tid)
			: undefined;
		const inField = (tids: number[]) => {
			if (runs) {
				for (const tid of tids) {
					if (tid >= 0) {
						mark(runs.field, tid);
					}
				}
			}
		};
		const onFour = (tids: number[]) => {
			for (const tid of tids) {
				const i = index.get(tid);
				if (i !== undefined) {
					ffCount[i]! += 1;
				}
			}
		};
		if (national.kind === "done") {
			champion = national.champion;
			onFour(national.finalFour);
		} else if (national.kind === "made") {
			inField(national.bracket.first.flat());
			champion = runBracket(national.bracket, onFour, onWin);
		} else {
			// How the committee sees each school: its rating as a margin a
			// game, plus its record (postseason.ts selectionScores).
			const scores = new Map<number, number>();
			for (let i = 0; i < n; i++) {
				scores.set(
					teams[i]!.tid,
					(trueEm[i]! * input.avgTempo) / 100 +
						12 * (pct(won[i]!, lost[i]!) - 0.5),
				);
			}
			const places = national.place(autoBids, scores);
			inField(places.flat());
			champion = runBracket(
				{
					first: places.map(
						(place) => [place[0] ?? -1, place[1] ?? -1] as [number, number],
					),
				},
				onFour,
				onWin,
			);
		}
		const ti = index.get(champion);
		if (ti !== undefined) {
			titleCount[ti]! += 1;
			if (runs) {
				runs.title[at + ti] = 1;
			}
		}
	}

	const toProb = (counts: Float64Array) =>
		new Map(teams.map((t, i) => [t.tid, counts[i]! / iterations]));
	return {
		title: toProb(titleCount),
		finalFour: toProb(ffCount),
		confTourney: toProb(confTourneyCount),
		confRegular: toProb(confRegCount),
		wins: new Map(teams.map((t, i) => [t.tid, winsOut[i]!])),
		iterations,
		runs,
	};
};

// A win total off a school's simulated wins: the half-point line nearest a
// coin flip around the median, as the pros' (sportsbookFutures.ts).
export const winTotalFromSamples = (samples: Uint8Array) => {
	const sorted = Array.from(samples).sort((a, b) => a - b);
	const median = sorted[Math.floor(sorted.length / 2)] ?? 0;
	const base = Math.round(median - 0.5) + 0.5;
	let best = { line: base, pOver: 0, dist: Infinity };
	for (let offset = -3; offset <= 3; offset++) {
		const line = base + offset;
		if (line < 0) {
			continue;
		}
		let over = 0;
		for (const w of sorted) {
			if (w > line) {
				over += 1;
			}
		}
		const pOver = over / Math.max(1, sorted.length);
		const dist = Math.abs(pOver - 0.5);
		if (dist < best.dist) {
			best = { line, pOver, dist };
		}
	}
	const mean = sorted.reduce((a, b) => a + b, 0) / Math.max(1, sorted.length);
	return { line: best.line, pOver: best.pOver, meanWins: mean };
};
