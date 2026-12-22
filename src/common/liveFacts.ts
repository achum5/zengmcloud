import { periodOfShort } from "./getPeriodName.ts";
import { getSeconds } from "./formatClock.ts";
import type {
	Game,
	LiveGameFacts,
	LiveGameLeader,
	LiveScore,
} from "./types.ts";
import { ballAfterScore, winProb } from "./winProb.ts";

// WHAT THERE IS TO SAY ABOUT A GAME BEING PLAYED LIVE, besides its score:
// who's leading each team and with what, how each quarter went, the chances
// each has from here, the run somebody's on.
//
// All of it from the game's own row, which every device has from the tip
// (it's hidden, not held back - see worker/util/liveGameGate.ts): when each
// score came and whose it was, and when each rebound, assist, steal, block
// and three did (Game.scoring, scorers, boxLog). It is read only as far as
// the score on the screen: whatever is shown of a game here has already
// happened in it, there for all to see.

// What a man did, in a row of Game.boxLog: `t, pid * BOX_KINDS + kind`.
export const BOX_LOG = ["trb", "ast", "stl", "blk", "tp"] as const;
export type BoxLogStat = (typeof BOX_LOG)[number];
const BOX_KINDS = 8;
export const boxLogCode = (pid: number, stat: BoxLogStat) =>
	pid * BOX_KINDS + BOX_LOG.indexOf(stat);

type FactsRow = Pick<
	Game,
	"scoring" | "scorers" | "boxLog" | "periodEnds" | "numPeriods" | "spread"
> & { teams: { players?: { pid: number; name?: string }[] }[] };

// A game's row, as far as this needs it.
export type LiveBook = {
	scoring: readonly number[];
	scorers: readonly number[];
	// (Undefined: it wasn't kept.)
	boxLog: readonly number[] | undefined;
	periodEnds: readonly number[];
	numPeriods: number;
	spread: number | undefined;
	men: Map<number, { side: 0 | 1; name: string }>;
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
				men.set(p.pid, { side, name: p.name });
			}
		}
	}
	return {
		scoring: row.scoring,
		scorers: row.scorers ?? [],
		boxLog: row.boxLog,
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

// The game as it stands at this score.
export const liveFacts = (book: LiveBook, score: LiveScore): LiveGameFacts => {
	const { scoring, scorers, periodEnds } = book;
	const pts: [number, number] = [0, 0];
	const byPeriod: [number[], number[]] = [[0], [0]];
	const lines = new Map<number, LiveGameLeader>();
	const line = (pid: number) => {
		let found = lines.get(pid);
		if (!found) {
			const man = book.men.get(pid);
			found = { pid, name: man?.name ?? "", pts: 0 };
			lines.set(pid, found);
		}
		return found;
	};
	const scored: Scored[] = [];
	let period = 0;
	let last: { t: number; side: 0 | 1 } | undefined;
	let leadChanges = 0;
	let ahead: 0 | 1 | undefined;
	let biggestLead: LiveGameFacts["biggestLead"];
	for (let i = 0; i + 2 < scoring.length; i += 3) {
		const t = scoring[i]!;
		const side = scoring[i + 1] === 1 ? 1 : 0;
		const worth = scoring[i + 2]!;
		if (pts[side] + worth > score.pts[side]) {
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
		const scorer = scorers[i / 3];
		if (scorer !== undefined && scorer >= 0) {
			line(Math.floor(scorer / 2)).pts += worth;
		}
	}

	const at = playedAt(book, score);
	const played = at?.played ?? last?.t ?? 0;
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
		const code = boxLog[i + 1]!;
		const stat = BOX_LOG[code % BOX_KINDS];
		if (stat) {
			const man = line(Math.floor(code / BOX_KINDS));
			man[stat] = (man[stat] ?? 0) + 1;
		}
	}

	const leaders: LiveGameFacts["leaders"] = [[], []];
	const rest = (man: LiveGameLeader) =>
		(man.trb ?? 0) + (man.ast ?? 0) + (man.stl ?? 0) + (man.blk ?? 0);
	const best = [...lines.values()].sort(
		(a, b) => b.pts - a.pts || rest(b) - rest(a) || a.pid - b.pid,
	);
	for (const man of best) {
		const side = book.men.get(man.pid)?.side;
		if (side !== undefined && leaders[side].length < LEADERS && man.pts > 0) {
			leaders[side].push(
				book.boxLog ? { ...man, trb: man.trb ?? 0, ast: man.ast ?? 0 } : man,
			);
		}
	}

	let homeChance: number | undefined;
	if (at) {
		const overtime = at.period >= book.numPeriods;
		const regS = periodEnds[book.numPeriods - 1] ?? periodEnds.at(-1)!;
		const start = periodEnds[at.period - 1] ?? 0;
		const ball =
			last && last.t >= start ? ballAfterScore(played - last.t) : 0.5;
		homeChance = Math.round(
			100 *
				winProb({
					margin: score.pts[0] - score.pts[1],
					secs: Math.max(
						0,
						(overtime ? periodEnds[at.period]! : regS) - played,
					),
					overtime,
					spread: book.spread ?? 0,
					regS,
					// (The team scored on has the ball.)
					ball: last?.side === 1 ? ball : 1 - ball,
				}),
		);
		homeChance = Math.min(99, Math.max(1, homeChance));
	}

	const run = currentRun(scored);
	return {
		byPeriod,
		leaders,
		leadChanges,
		...(biggestLead ? { biggestLead } : {}),
		...(homeChance !== undefined ? { homeChance } : {}),
		...(run ? { run } : {}),
	};
};
