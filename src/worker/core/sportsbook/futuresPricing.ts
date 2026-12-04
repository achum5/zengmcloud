import {
	futuresTailVig,
	SPORTSBOOK_FUTURES_VIG,
} from "../../../common/sportsbook.ts";
import { mcShade } from "../../../common/sportsbookOdds.ts";

// HOW THE TEAM FUTURES BOARDS ARE PRICED (title, conference, division).
//
// A book sets its futures off its own season simulation, then does three
// things to the raw numbers before they go up: it holds more on the
// longshots than on the favourites (futuresHeldProb), it keeps the far end of
// the board in order (a 48-win team is never the same price as a 25-win
// team), and it posts the prices off a ladder of round numbers (+5000, never
// +5070).
//
// The simulation's own numbers are not touched above the tail: graded
// against 102 seasons the game actually played (linesAudit.test.ts, every
// board from preseason to the finals), its title, conference and division
// chances came in where it put them, the finals between the two conference
// champions included. A book that was surer or less sure would just be
// wrong.
//
// The far end: the season simulation plays 4,000 seasons, which is plenty
// for the top of a board and nothing at the bottom. A team that won the
// title in none of them is not a 0% team, it is a team the simulation can't
// tell apart from the others it never saw win, and those used to pile up
// together at one cap price (+30000 for half the league, a 48-win team
// included). So a team the simulation saw win at least ten times keeps its
// own number (shaded up by its sampling error), and below that a team's
// chance falls away from the last of those teams by a fixed factor per
// projected win, from no higher than a team the simulation saw win ten
// times - never below what its own handful of simulated wins says it is,
// and nobody further down the projected standings priced shorter than
// anybody above him. A tail priced off its neighbours is priced short of
// what the simulation alone would say, as books price their long shots. The title tail
// is the conference tail times the smallest chance a team above it in that
// conference has of winning the final from there, so a team is always a
// longer price to win the title than to win his conference.

// Fewer wins than this in the simulation and a team's number is read off the
// teams above it instead.
export const RELIABLE_HITS = 10;

// How fast the chance falls per projected win in the tail, as a log (a
// factor of e^-0.3, about 0.74, a win). Measured on audited boards, within
// each market: about 0.45 in a division, where the wins decide it, and less
// where the playoffs do.
export const TAIL_SLOPE = {
	title: 0.25,
	conference: 0.3,
	division: 0.45,
};

// The most a tail team can be read at: what it takes to be a reliable team.
// Nobody the simulation saw win nine times or fewer is priced as if it
// had seen ten.
const tailCeiling = (iterations: number) => RELIABLE_HITS / iterations;

// A tail team's own number, shaded up one sampling error.
const ownTail = (p: number, iterations: number) =>
	p > 0 ? p + Math.sqrt((p * (1 - p)) / iterations) : 0;

// The longest price each board offers, as real books post them: a title
// board runs to +100000, a conference to +50000, a five-team division to
// +25000. The tail model above keeps a team at the cap only when it really
// is that far down.
export const FUTURES_CAPS = {
	title: 100_000,
	conference: 50_000,
	division: 25_000,
};

// The price ladder: the numbers a book posts. Steps widen as prices lengthen.
const LADDER_STEPS: [number, number][] = [
	[200, 5],
	[300, 10],
	[500, 25],
	[1000, 50],
	[2000, 100],
	[5000, 250],
	[10_000, 500],
	[20_000, 1000],
	[50_000, 2500],
	[100_000, 5000],
];
export const FUTURES_LADDER: number[] = (() => {
	const out: number[] = [];
	let x = 100;
	for (const [upTo, step] of LADDER_STEPS) {
		while (x < upTo) {
			out.push(x);
			x += step;
		}
	}
	out.push(100_000);
	return out;
})();

// The rung at or below `x` (longshots: round toward the shorter price).
const rungAtOrBelow = (x: number) => {
	let lo = 0;
	let hi = FUTURES_LADDER.length - 1;
	if (x < FUTURES_LADDER[0]!) {
		return FUTURES_LADDER[0]!;
	}
	while (lo < hi) {
		const mid = Math.ceil((lo + hi) / 2);
		if (FUTURES_LADDER[mid]! <= x) {
			lo = mid;
		} else {
			hi = mid - 1;
		}
	}
	return FUTURES_LADDER[lo]!;
};

// The rung at or above `x` (favourites: round toward the bigger lay).
const rungAtOrAbove = (x: number) => {
	for (const rung of FUTURES_LADDER) {
		if (rung >= x) {
			return rung;
		}
	}
	return Math.ceil(x / 1000) * 1000;
};

// The futures hold, applied to the odds of an outcome: the base futures vig
// plus the tail ramp (see futuresTailVig and probToAmericanOnOdds).
export const futuresHeldProb = (p: number) => {
	const q = Math.min(1, Math.max(0, p));
	const r = 1 + futuresTailVig(q, SPORTSBOOK_FUTURES_VIG);
	return (q * r) / (1 - q + q * r);
};

// A team futures price: held, on the ladder, rounded toward the book, capped.
// A chance of nothing goes up at the cap.
export const priceTeamFuture = (p: number, cap: number) => {
	const held = futuresHeldProb(p);
	if (held <= 0) {
		return cap;
	}
	if (held >= 1) {
		return -100_000;
	}
	if (held >= 0.5) {
		return -rungAtOrAbove((100 * held) / (1 - held));
	}
	return Math.min(cap, rungAtOrBelow((100 * (1 - held)) / held));
};

export type TailTeam = {
	tid: number;
	// Share of simulated seasons won.
	p: number;
	// Projected final wins - the win total line - which the tail is ordered
	// and spaced on.
	x: number;
};

// Keep a tail in order: walking up from its weakest team, nobody is priced
// longer than a team below him (raises only, so never a longer price).
const orderTail = (tail: TailTeam[], est: Map<number, number>) => {
	const sorted = [...tail].sort((a, b) => a.x - b.x || a.p - b.p);
	let floor = 0;
	for (const t of sorted) {
		const v = Math.max(est.get(t.tid)!, floor);
		est.set(t.tid, v);
		floor = v;
	}
};

// One single-winner market's chances, before the hold: the simulation's
// (shaded by its sampling error) for teams it saw win often enough, the
// tail read off them. Every team in `teams` is one market (a division, a
// conference, the league).
export const smoothMarket = (
	teams: TailTeam[],
	iterations: number,
	slope: number,
): Map<number, number> => {
	const est = new Map<number, number>();
	const reliable = teams.filter((t) => t.p * iterations >= RELIABLE_HITS);
	const tail = teams.filter((t) => t.p * iterations < RELIABLE_HITS);
	for (const t of reliable) {
		est.set(t.tid, Math.min(1, mcShade(t.p, iterations)));
	}
	if (tail.length === 0) {
		return est;
	}
	// Anchored on the least likely reliable team (or, with none, at the
	// ceiling from the best of the tail).
	const ceiling = tailCeiling(iterations);
	const anchor = [...reliable].sort((a, b) => a.p - b.p)[0];
	const anchorP = anchor ? est.get(anchor.tid)! : ceiling;
	const anchorX = anchor ? anchor.x : Math.max(...tail.map((t) => t.x));
	for (const t of tail) {
		const read = Math.min(
			ceiling,
			anchorP * Math.exp(slope * Math.min(0, t.x - anchorX)),
		);
		est.set(t.tid, Math.max(read, ownTail(t.p, iterations)));
	}
	orderTail(tail, est);
	return est;
};

// However the final looks from here, a conference champion read off the
// tail is given at least this chance in it. Graded on 102 seasons, the
// finals the bracket made a 90% favourite went to the underdog about twice
// as often as that says (small numbers, but one way), and a champion the
// simulation gave no chance at all in 4,000 seasons turned up once: a team
// that wins its conference against the odds is not a team to write off in
// the final.
const FINAL_SHARE_FLOOR = 0.1;

// The title market where the playoffs run by conference: reliable teams the
// simulation's, the tail its conference chance times the smallest chance a
// team of that conference above it has of winning the final from there.
export const smoothTitleByConf = ({
	teams,
	confRaw,
	confEst,
	iterations,
}: {
	teams: (TailTeam & { cid: number })[];
	confRaw: Map<number, number>;
	confEst: Map<number, number>;
	iterations: number;
}): Map<number, number> => {
	const est = new Map<number, number>();
	const cids = [...new Set(teams.map((t) => t.cid))];
	for (const cid of cids) {
		const inConf = teams.filter((t) => t.cid === cid);
		const reliable = inConf.filter(
			(t) =>
				t.p * iterations >= RELIABLE_HITS &&
				(confRaw.get(t.tid) ?? 0) * iterations >= RELIABLE_HITS,
		);
		const ratios = reliable.map((t) => t.p / confRaw.get(t.tid)!);
		// No team of the conference reliable in both: its whole share of
		// titles, as a conference champion's chance in the final.
		const finalShare = Math.max(
			FINAL_SHARE_FLOOR,
			ratios.length > 0
				? Math.min(...ratios)
				: Math.min(
						1,
						inConf.reduce((s, t) => s + t.p, 0),
					),
		);
		const tail: TailTeam[] = [];
		for (const t of inConf) {
			if (t.p * iterations >= RELIABLE_HITS) {
				est.set(t.tid, Math.min(1, mcShade(t.p, iterations)));
			} else {
				const read = Math.min(
					tailCeiling(iterations),
					(confEst.get(t.tid) ?? 0) * finalShare,
				);
				est.set(t.tid, Math.max(read, ownTail(t.p, iterations)));
				tail.push(t);
			}
		}
		orderTail(tail, est);
	}
	return est;
};
