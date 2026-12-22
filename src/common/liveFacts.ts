import { periodOfShort } from "./getPeriodName.ts";
import { getSeconds } from "./formatClock.ts";
import { decodeStints, type Stint } from "./stints.ts";
import type { Game, LiveBox, LiveGameFacts, LiveScore } from "./types.ts";
import { liveSpread } from "./liveOdds.ts";
import { marginOfSpread } from "./sportsbookOdds.ts";
import { ballAfterScore, winProb, type Standing } from "./winProb.ts";

// WHAT THERE IS TO SAY ABOUT A GAME BEING PLAYED LIVE, besides its score:
// who's leading each team and with what, how each quarter went, the spread
// from here, the run somebody's on; and its box score so far.
//
// All of it from the game's own row, which every device has from the tip
// (it's hidden, not held back - see worker/util/liveGameGate.ts): when each
// score came and whose it was, and when everything else in a box score did
// (Game.scoring, scorers, boxLog, stints). It is read only as far as
// the score on the screen: whatever is shown of a game here has already
// happened in it, there for all to see.

// What a man did, in a row of Game.boxLog: `t, who and what`. The first five
// are `pid * 8 + kind`; the rest came later, `(pid * 8 + kind) * 8 + 7`,
// which anything from before them passes over. A rebound on offense is there
// twice, as a rebound and as that.
const BOX_LOG = ["trb", "ast", "stl", "blk", "tp"] as const;
const BOX_LOG_MORE = [
	"fg2",
	"miss2",
	"miss3",
	"ft",
	"missFt",
	"orb",
	"tov",
	"pf",
] as const;
export type BoxLogStat =
	| (typeof BOX_LOG)[number]
	| (typeof BOX_LOG_MORE)[number];
const BOX_KINDS = 8;
const MORE = 7;
export const boxLogCode = (pid: number, stat: BoxLogStat) => {
	const more = (BOX_LOG_MORE as readonly string[]).indexOf(stat);
	return more >= 0
		? (pid * BOX_KINDS + more) * BOX_KINDS + MORE
		: pid * BOX_KINDS + (BOX_LOG as readonly string[]).indexOf(stat);
};
const isMore = (code: number) => code % BOX_KINDS === MORE;
const readBoxLogCode = (
	code: number,
): { pid: number; stat: BoxLogStat | undefined } => {
	const rest = Math.floor(code / BOX_KINDS);
	return isMore(code)
		? {
				pid: Math.floor(rest / BOX_KINDS),
				stat: BOX_LOG_MORE[rest % BOX_KINDS],
			}
		: { pid: rest, stat: BOX_LOG[code % BOX_KINDS] };
};

type FactsRow = Pick<
	Game,
	| "scoring"
	| "scorers"
	| "boxLog"
	| "stints"
	| "periodEnds"
	| "numPeriods"
	| "spread"
> & {
	teams: {
		players?: {
			pid: number;
			name?: string;
			pos?: string;
			injury?: { newThisGame?: boolean };
		}[];
	}[];
};

// A game's row, as far as this needs it.
export type LiveBook = {
	scoring: readonly number[];
	scorers: readonly number[];
	// (Undefined: it wasn't kept.)
	boxLog: readonly number[] | undefined;
	// The log has all of a box score (not only rebounds, assists, steals,
	// blocks and threes, as at first).
	fullBox: boolean;
	stints: readonly Stint[];
	periodEnds: readonly number[];
	numPeriods: number;
	spread: number | undefined;
	// (hurt: he's hurt in it, which nobody knows till he has come off -
	// see gameSoFar.)
	men: Map<number, { side: 0 | 1; name: string; pos: string; hurt: boolean }>;
};

// Undefined for a game that kept no times (another sport's, an old one).
export const liveBook = (row: FactsRow): LiveBook | undefined => {
	if (!row.scoring?.length || !row.periodEnds?.length) {
		return undefined;
	}
	const men: LiveBook["men"] = new Map();
	for (const side of [0, 1] as const) {
		for (const p of row.teams[side]?.players ?? []) {
			if (p.name) {
				men.set(p.pid, {
					side,
					name: p.name,
					pos: p.pos ?? "",
					hurt: !!p.injury?.newThisGame,
				});
			}
		}
	}
	return {
		scoring: row.scoring,
		scorers: row.scorers ?? [],
		boxLog: row.boxLog,
		fullBox: !!row.boxLog?.some((code, i) => i % 2 === 1 && isMore(code)),
		stints: decodeStints(row.stints),
		periodEnds: row.periodEnds,
		numPeriods: row.numPeriods ?? 4,
		spread: row.spread,
		men,
	};
};

// Seconds of game played, by the clock on the screen. Undefined where there's
// none to go by (an Elam ending).
const playedAt = (book: LiveBook, { q, clock }: LiveScore) => {
	const overtime = /^(\d*)OT$/.exec(q);
	const period = overtime
		? book.numPeriods + (overtime[1] === "" ? 1 : Number(overtime[1])) - 1
		: (periodOfShort(q)?.period ?? Number.NaN) - 1;
	const to = book.periodEnds[period];
	if (to === undefined || clock.trim() === "") {
		return undefined;
	}
	return { period, played: to - Math.ceil(getSeconds(clock)) };
};

const LEADERS = 2;
// A run is worth a word from this many points, against no more than this
// share of them given up.
const RUN_PTS = 8;
const RUN_GIVEN_UP = 0.25;

type Scored = { side: 0 | 1; pts: number };

// The run a team is on: of the stretches up to now that began with a score of
// its own, the one it won by the most.
const currentRun = (scored: readonly Scored[]): LiveGameFacts["run"] => {
	let best: LiveGameFacts["run"];
	const pts: [number, number] = [0, 0];
	for (let i = scored.length - 1; i >= 0; i--) {
		const { side, pts: worth } = scored[i]!;
		pts[side] += worth;
		const own = pts[side];
		const other = pts[side === 0 ? 1 : 0];
		if (
			own >= RUN_PTS &&
			other <= own * RUN_GIVEN_UP &&
			(!best || own - other > best.pts[0] - best.pts[1])
		) {
			best = { side, pts: [own, other] };
		}
	}
	return best;
};

type Line = { pid: number; pts: number } & Record<BoxLogStat, number>;

// The book, read as far as this score.
const readTo = (book: LiveBook, score: LiveScore) => {
	const { scoring, scorers, periodEnds } = book;
	const pts: [number, number] = [0, 0];
	const byPeriod: [number[], number[]] = [[0], [0]];
	const lines = new Map<number, Line>();
	const line = (pid: number) => {
		let found = lines.get(pid);
		if (!found) {
			found = {
				pid,
				pts: 0,
				trb: 0,
				ast: 0,
				stl: 0,
				blk: 0,
				tp: 0,
				fg2: 0,
				miss2: 0,
				miss3: 0,
				ft: 0,
				missFt: 0,
				orb: 0,
				tov: 0,
				pf: 0,
			};
			lines.set(pid, found);
		}
		return found;
	};
	const scored: Scored[] = [];
	let period = 0;
	let last: { t: number; side: 0 | 1 } | undefined;
	// When the next score comes, which isn't up yet.
	let nextAt = Infinity;
	for (let i = 0; i + 2 < scoring.length; i += 3) {
		const t = scoring[i]!;
		const side = scoring[i + 1] === 1 ? 1 : 0;
		const worth = scoring[i + 2]!;
		if (pts[side] + worth > score.pts[side]) {
			nextAt = t;
			break;
		}
		pts[side] += worth;
		while (t > periodEnds[period]! && period + 1 < periodEnds.length) {
			period += 1;
			byPeriod[0].push(0);
			byPeriod[1].push(0);
		}
		byPeriod[side][period]! += worth;
		scored.push({ side, pts: worth });
		last = { t, side };
		const scorer = scorers[i / 3];
		if (scorer !== undefined && scorer >= 0) {
			line(Math.floor(scorer / 2)).pts += worth;
		}
	}

	const at = playedAt(book, score);
	// (A league mate's clock and score can be a step apart: everything up to
	// the last score that's up has happened, and nothing from the next one on.)
	const played = Math.max(last?.t ?? 0, Math.min(at?.played ?? 0, nextAt - 1));
	if (at) {
		while (period < at.period) {
			period += 1;
			byPeriod[0].push(0);
			byPeriod[1].push(0);
		}
	}

	const boxLog = book.boxLog ?? [];
	for (let i = 0; i + 1 < boxLog.length; i += 2) {
		if (boxLog[i]! > played) {
			continue;
		}
		const { pid, stat } = readBoxLogCode(boxLog[i + 1]!);
		if (stat) {
			line(pid)[stat] += 1;
		}
	}
	return { byPeriod, lines, scored, last, at, played };
};
type ReadTo = ReturnType<typeof readTo>;

// Who has the ball, and how they got it (score: the other team did).
export type BallGot = "score" | "drb" | "orb" | "stl" | "tov";
type Ball = { side: 0 | 1; got: BallGot; t: number };

// From what a man of `side` did.
const ballFrom = (
	stat: BoxLogStat,
	side: 0 | 1,
): { side: 0 | 1; got: BallGot } | undefined => {
	const other = side === 0 ? 1 : 0;
	switch (stat) {
		case "ast":
		case "blk":
		case "pf":
			return undefined;
		case "trb":
			return { side, got: "drb" };
		case "orb":
		case "stl":
			return { side, got: stat };
		// (A miss nobody has the rebound of went out: theirs, most often.)
		case "tov":
		case "miss2":
		case "miss3":
		case "missFt":
			return { side: other, got: "tov" };
		default:
			return { side: other, got: "score" };
	}
};

// Whose ball it is, by the last anyone did with it in this period. Undefined:
// it has just begun, or the game kept too little to say.
const ballNow = (
	book: LiveBook,
	{ at, last, played }: ReadTo,
): Ball | undefined => {
	const from = book.periodEnds[(at?.period ?? 0) - 1] ?? 0;
	let ball: Ball | undefined;
	if (book.fullBox && book.boxLog) {
		for (let i = 0; i + 1 < book.boxLog.length; i += 2) {
			const t = book.boxLog[i]!;
			if (t > played) {
				break;
			}
			const { pid, stat } = readBoxLogCode(book.boxLog[i + 1]!);
			const side = book.men.get(pid)?.side;
			const got =
				side === undefined || !stat ? undefined : ballFrom(stat, side);
			if (got) {
				ball = { ...got, t };
			}
		}
	} else if (last) {
		// (The team scored on.)
		ball = { side: last.side === 0 ? 1 : 0, got: "score", t: last.t };
	}
	return ball && (ball.t > from || from === 0) ? ball : undefined;
};

// Where it stands, for the spread and the chances from here. Undefined with no
// clock to go by.
const standingNow = (book: LiveBook, score: LiveScore, now: ReadTo) => {
	const { at } = now;
	if (!at) {
		return undefined;
	}
	const { periodEnds } = book;
	const overtime = at.period >= book.numPeriods;
	const regS = periodEnds[book.numPeriods - 1] ?? periodEnds.at(-1)!;
	const ball = ballNow(book, now);
	const has = ball ? ballAfterScore(at.played - ball.t) : 0.5;
	return {
		margin: score.pts[0] - score.pts[1],
		secs: Math.max(0, (overtime ? periodEnds[at.period]! : regS) - at.played),
		overtime,
		spread: book.spread ?? 0,
		regS,
		ball: ball?.side === 1 ? 1 - has : has,
	} satisfies Standing;
};
export const liveStanding = (book: LiveBook, score: LiveScore) =>
	standingNow(book, score, readTo(book, score));

// Which of two looks at a game is the later one: the more points, then the
// more of it played.
export const laterScore = (
	book: LiveBook,
	a: LiveScore,
	b: LiveScore,
): LiveScore => {
	const points = ({ pts }: LiveScore) => pts[0] + pts[1];
	if (points(a) !== points(b)) {
		return points(a) > points(b) ? a : b;
	}
	const played = (score: LiveScore) =>
		playedAt(book, score)?.played ?? Infinity;
	return played(b) > played(a) ? b : a;
};

// How much is riding on the next basket (LiveGameFacts.swing).
const SWING_POINTS = 3;
const swingOf = (standing: Standing) => {
	const chance = (more: number) =>
		winProb({ ...standing, margin: standing.margin + more });
	return Math.round(100 * (chance(SWING_POINTS) - chance(-SWING_POINTS))) / 100;
};

// The game as it stands at this score.
export const liveFacts = (book: LiveBook, score: LiveScore): LiveGameFacts => {
	const now = readTo(book, score);
	const { byPeriod, lines, scored } = now;

	const pts: [number, number] = [0, 0];
	let leadChanges = 0;
	let ahead: 0 | 1 | undefined;
	let biggestLead: LiveGameFacts["biggestLead"];
	for (const { side, pts: worth } of scored) {
		pts[side] += worth;
		const by = pts[side] - pts[side === 0 ? 1 : 0];
		if (by > 0) {
			if (ahead !== undefined && ahead !== side) {
				leadChanges += 1;
			}
			ahead = side;
			if (by > (biggestLead?.by ?? 0)) {
				biggestLead = { side, by };
			}
		}
	}

	const leaders: LiveGameFacts["leaders"] = [[], []];
	const rest = (man: Line) => man.trb + man.ast + man.stl + man.blk;
	const best = [...lines.values()].sort(
		(a, b) => b.pts - a.pts || rest(b) - rest(a) || a.pid - b.pid,
	);
	for (const { pid, pts, trb, ast, stl, blk, tp } of best) {
		const man = book.men.get(pid);
		if (man && leaders[man.side].length < LEADERS && pts > 0) {
			leaders[man.side].push({
				pid,
				name: man.name,
				pts,
				...(book.boxLog
					? {
							trb,
							ast,
							...(stl > 0 ? { stl } : {}),
							...(blk > 0 ? { blk } : {}),
							...(tp > 0 ? { tp } : {}),
						}
					: {}),
			});
		}
	}

	const standing = standingNow(book, score, now);
	const run = currentRun(scored);
	return {
		byPeriod,
		leaders,
		leadChanges,
		...(biggestLead ? { biggestLead } : {}),
		...(standing
			? {
					// (The Sportsbook's line, that is, but for who's out hurt.)
					spread: liveSpread({
						...standing,
						spread: marginOfSpread(standing.spread),
					}),
					swing: swingOf(standing),
				}
			: {}),
		...(run ? { run } : {}),
	};
};

// THE BOX SCORE AT THIS SCORE: every man who has been on the floor, home's
// then away's, as a played game's row has him.
export const liveBox = (book: LiveBook, score: LiveScore): LiveBox => {
	const now = readTo(book, score);
	const teams: LiveBox["teams"] = [[], []];
	const spans = new Map(book.stints.map((stint) => [stint.pid, stint.spans]));
	for (const [pid, { side, name, pos }] of book.men) {
		const on = (spans.get(pid) ?? []).filter(([from]) => from <= now.played);
		const line = now.lines.get(pid);
		if (on.length === 0 && !line) {
			continue;
		}
		const secs = on.reduce(
			(sum, [from, to]) => sum + Math.min(to, now.played) - from,
			0,
		);
		const {
			pts = 0,
			trb = 0,
			ast = 0,
			stl = 0,
			blk = 0,
			tp = 0,
			fg2 = 0,
			miss2 = 0,
			miss3 = 0,
			ft = 0,
			missFt = 0,
			orb = 0,
			tov = 0,
			pf = 0,
		} = line ?? {};
		teams[side].push({
			pid,
			name,
			pos,
			min: secs / 60,
			pts,
			fg: fg2 + tp,
			fga: fg2 + tp + miss2 + miss3,
			tp,
			tpa: tp + miss3,
			ft,
			fta: ft + missFt,
			orb,
			drb: trb - orb,
			ast,
			stl,
			blk,
			tov,
			pf,
		});
	}
	return {
		byPeriod: now.byPeriod,
		kept: book.fullBox ? "all" : book.boxLog ? "some" : "pts",
		teams,
	};
};

// WHERE THE GAME STANDS at this score, all a sim needs to pick it up from here
// and play the rest (GameSim.basketball's `soFar`): the clock, every man's box
// score and his stints, who's on the floor and who won't be back, the team
// fouls, whose ball it is. Like everything here, nothing in it from after this
// moment: the same, to the bit, as if the game had stopped here.
export type ManSoFar = Omit<Line, "miss2" | "miss3" | "fg2" | "missFt"> & {
	fg: number;
	fga: number;
	tpa: number;
	fta: number;
	// His stints (seconds of game played), the one he's on to now.
	spans: [number, number][];
	on: boolean;
	// Hurt in this game, and off.
	out: boolean;
};
export type GameSoFar = {
	// The period being played (from 0) - or just over, with nothing left.
	period: number;
	// On its clock, and played in all (seconds).
	left: number;
	played: number;
	byPeriod: [number[], number[]];
	teams: [ManSoFar[], ManSoFar[]];
	// Whose ball it is, how they got it and how long ago (seconds). Undefined:
	// the period hasn't begun, or nobody can say.
	ball?: { side: 0 | 1; got: BallGot; since: number };
	// Who had the first ball of the game (the other team starts the second
	// quarter).
	openedWith?: 0 | 1;
	// Team fouls, this period and in its last two minutes.
	fouls: [number, number];
	lateFouls: [number, number];
};

const LATE_FOULS_S = 120;

export const gameSoFar = (
	book: LiveBook,
	score: LiveScore,
): GameSoFar | undefined => {
	const now = readTo(book, score);
	const { at, played, lines, byPeriod } = now;
	if (!at || !book.fullBox) {
		return undefined;
	}
	const { period } = at;
	const from = book.periodEnds[period - 1] ?? 0;
	const to = book.periodEnds[period]!;
	const over = at.played >= to;

	const fouls: [number, number] = [0, 0];
	const lateFouls: [number, number] = [0, 0];
	let openedWith: 0 | 1 | undefined;
	const boxLog = book.boxLog ?? [];
	for (let i = 0; i + 1 < boxLog.length; i += 2) {
		const t = boxLog[i]!;
		if (t > played) {
			break;
		}
		const { pid, stat } = readBoxLogCode(boxLog[i + 1]!);
		const side = book.men.get(pid)?.side;
		if (side === undefined || !stat) {
			continue;
		}
		const theirs = stat === "pf" || stat === "stl" || stat === "trb";
		openedWith ??= theirs ? (side === 0 ? 1 : 0) : side;
		if (stat === "pf" && t > from) {
			fouls[side] += 1;
			if (to - t <= LATE_FOULS_S) {
				lateFouls[side] += 1;
			}
		}
	}
	const ball = ballNow(book, now);

	const stints = new Map(book.stints.map((stint) => [stint.pid, stint.spans]));
	const teams: GameSoFar["teams"] = [[], []];
	for (const [pid, { side, hurt }] of book.men) {
		const all = stints.get(pid) ?? [];
		// (On a break it's who finished the period: who comes back out isn't
		// known.)
		const begun = all.filter(([on]) => (over ? on < played : on <= played));
		const last = begun.at(-1);
		const {
			fg2 = 0,
			miss2 = 0,
			miss3 = 0,
			missFt = 0,
			pts = 0,
			trb = 0,
			ast = 0,
			stl = 0,
			blk = 0,
			tp = 0,
			ft = 0,
			orb = 0,
			tov = 0,
			pf = 0,
		} = lines.get(pid) ?? {};
		teams[side].push({
			pid,
			pts,
			trb,
			ast,
			stl,
			blk,
			tp,
			ft,
			orb,
			tov,
			pf,
			fg: fg2 + tp,
			fga: fg2 + tp + miss2 + miss3,
			tpa: tp + miss3,
			fta: ft + missFt,
			spans: begun.map(([on, off]) => [on, Math.min(off, played)]),
			on: last !== undefined && (over ? last[1] >= played : last[1] > played),
			out:
				hurt &&
				last !== undefined &&
				begun.length === all.length &&
				last[1] <= played,
		});
	}

	return {
		period,
		left: Math.max(0, to - at.played),
		played: at.played,
		byPeriod,
		teams,
		...(ball
			? {
					ball: {
						side: ball.side,
						got: ball.got,
						since: Math.max(0, played - ball.t),
					},
				}
			: {}),
		...(openedWith !== undefined ? { openedWith } : {}),
		fouls,
		lateFouls,
	};
};
