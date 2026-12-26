import { finishOf } from "./liveGameWording.basketball.ts";
import { clipLines, cutReel, isMade } from "./recapReel.ts";
import type { ScoutTrait } from "./scoutTraits.ts";

// A PROSPECT'S TAPE: the plays of his own games that show what he's good and
// bad at (his scouting report - see worker/core/collegeLevel/scouting.ts), as
// a draft outlet cuts its strengths and weaknesses video. Each game he plays
// is read as it is simmed, for the few traits his report is about only, and
// the best examples of it cut out the way a recap's plays are (recapReel.ts):
// its own possession, played in 3D on its own.
//
// Basketball's play-by-play only. Presentation only: it reads the game, it
// never touches the sim.

export type ScoutPlay = {
	// The line the play is, and the first and one-past-last of the lines shown
	// with it, in the tape's events (as a RecapPlay's).
	i: number;
	from: number;
	to: number;
	// How good an example it is.
	w: number;
	// The prospect, his side (0: home), what it shows, and which way.
	pid: number;
	t: 0 | 1;
	trait: ScoutTrait;
	good: boolean;
	// What happened: "Dunk", "Missed three".
	word: string;
	period: number;
	clock: number;
};

export type ScoutTape = { events: any[]; plays: ScoutPlay[] };

// What a prospect's report is about.
export type ScoutWants = {
	pid: number;
	t: 0 | 1;
	strengths: readonly ScoutTrait[];
	weaknesses: readonly ScoutTrait[];
};

// How many examples of each trait a prospect's tape has, and the most of
// them from one game (so it isn't one night's).
export const TAPE_PLAYS = 3;
export const TAPE_PLAYS_A_GAME = 2;

type Line = { type: string; pid?: number; t?: 0 | 1; [key: string]: any };
type Near = {
	// The line of play before it and after it.
	before: Line | undefined;
	after: Line | undefined;
};
type Shown = { w: number; word: string };

const andOne = (e: Line) => (e.type.endsWith("AndOne") ? 1.5 : 0);
const isBlk = (e: Line | undefined) => !!e?.type.startsWith("blk");
const AT_RIM_SHOT = /^(fg|miss|blk|fga)(AtRim|PutBack|TipIn)/;
const atRim = (e: Line) => AT_RIM_SHOT.test(e.type);
const POST_SHOT = /^(fg|miss|blk)LowPost/;
const MID_SHOT = /^(fg|miss|blk)MidRange/;
const THREE_SHOT = /^(tp|missTp|blkTp)/;
const isThree = (e: Line) => THREE_SHOT.test(e.type);
const made = (e: Line) => isMade(e.type);

type FinishOf = (e: Line) => ReturnType<typeof finishOf>;
const dunked = (finish: ReturnType<typeof finishOf>) =>
	finish === "dunk" || finish === "poster";

const makeWord = (e: Line, finish: ReturnType<typeof finishOf>): string => {
	const kind = isThree(e)
		? "Three"
		: dunked(finish) && /^fg(PutBack|TipIn)/.test(e.type)
			? "Putback dunk"
			: finish === "poster"
				? "Poster dunk"
				: finish === "dunk"
					? "Dunk"
					: e.type.startsWith("fgTipIn") || e.tip
						? "Tip-in"
						: e.type.startsWith("fgPutBack")
							? "Putback"
							: atRim(e)
								? "Layup"
								: POST_SHOT.test(e.type)
									? "Hook shot"
									: "Jumper";
	return andOne(e) > 0 ? `${kind}, and-one` : kind;
};
// (In the middle of a word: "Assist on a dunk".)
const aMake = (word: string) => `a ${word.toLowerCase()}`;

// His own shot, blocked by the other side.
const hisBlocked = (e: Line, near: Near, pid: number) =>
	isBlk(e) && e.pid !== pid && near.before?.pid === pid;
// The basket he was the man on.
const onHim = (e: Line, pid: number) =>
	made(e) && atRim(e) && e.pidDefense === pid;

// A good example of each trait, and a bad one: the line that is it (else
// undefined), and how good a one. (A trait with nothing in the play-by-play
// that is that man's own doing has none: nobody is charged with a rebound he
// didn't get.)
type Reader = (
	e: Line,
	pid: number,
	near: Near,
	finish: FinishOf,
) => Shown | undefined;

const own =
	(test: (e: Line) => boolean, w: number): Reader =>
	(e, pid, _near, finish) =>
		e.pid === pid && made(e) && test(e)
			? { w: w + andOne(e), word: makeWord(e, finish(e)) }
			: undefined;

// (`blocked`: how much one of them blocked says about him.)
const missed =
	(test: (e: Line) => boolean, word: string, blocked: number): Reader =>
	(e, pid, near, finish) => {
		if (!test(e) || made(e)) {
			return undefined;
		}
		if (hisBlocked(e, near, pid)) {
			return { w: blocked, word: "Shot blocked" };
		}
		if (e.pid !== pid || !e.type.startsWith("miss")) {
			return undefined;
		}
		// (A heave at the buzzer says nothing about his shot.)
		if (near.before?.desperation === true) {
			return undefined;
		}
		return { w: finish(e) === "brick" ? 2 : 1, word };
	};

export const READERS: Record<
	ScoutTrait,
	{ good: Reader; bad: Reader | undefined }
> = {
	three: {
		good: own(isThree, 2),
		bad: missed(isThree, "Missed three", 1),
	},
	mid: {
		good: own((e) => MID_SHOT.test(e.type), 2),
		bad: missed((e) => MID_SHOT.test(e.type), "Missed jumper", 1),
	},
	rim: {
		good: (e, pid, _near, finish) =>
			e.pid === pid && made(e) && atRim(e)
				? {
						w: 2 + andOne(e) + (dunked(finish(e)) ? 1 : 0),
						word: makeWord(e, finish(e)),
					}
				: undefined,
		bad: missed(atRim, "Missed at the rim", 3),
	},
	post: {
		good: own((e) => POST_SHOT.test(e.type), 2),
		bad: missed((e) => POST_SHOT.test(e.type), "Missed in the post", 2.5),
	},
	handle: {
		// (On his own: nobody set it up. To the rim, or a shot off the dribble.)
		good: (e, pid, _near, finish) => {
			if (e.pid !== pid || !made(e) || typeof e.pidAst === "number") {
				return undefined;
			}
			if (/^fgAtRim/.test(e.type)) {
				return {
					w: 2.5 + andOne(e) + (dunked(finish(e)) ? 1 : 0),
					word: makeWord(e, finish(e)),
				};
			}
			return isThree(e) || MID_SHOT.test(e.type)
				? {
						w: 1.5 + andOne(e),
						word: `Pull-up ${makeWord(e, finish(e)).toLowerCase()}`,
					}
				: undefined;
		},
		bad: (e, pid) =>
			e.type === "stl" && e.pidTov === pid
				? { w: 2, word: "Turnover" }
				: e.type === "tov" && e.pid === pid
					? { w: 1, word: "Turnover" }
					: undefined,
	},
	passing: {
		good: (e, pid, _near, finish) => {
			if (!made(e) || e.pidAst !== pid) {
				return undefined;
			}
			const f = finish(e);
			return {
				w: 1.5 + (dunked(f) ? 2 : isThree(e) ? 1 : atRim(e) ? 0.5 : 0),
				word: `Assist on ${aMake(makeWord(e, f))}`,
			};
		},
		bad: (e, pid) =>
			e.type === "tov" && e.pid === pid
				? { w: e.outOfBounds ? 2 : 1, word: "Turnover" }
				: e.type === "stl" && e.pidTov === pid
					? { w: 1.5, word: "Turnover" }
					: undefined,
	},
	rebounding: {
		good: (e, pid, near, finish) =>
			e.pid !== pid
				? undefined
				: /^fg(PutBack|TipIn)/.test(e.type)
					? { w: 3 + andOne(e), word: makeWord(e, finish(e)) }
					: e.type === "orb" && !near.after?.type.startsWith("fgaPutBack")
						? { w: 2, word: "Offensive rebound" }
						: e.type === "drb"
							? { w: 1, word: "Defensive rebound" }
							: undefined,
		bad: undefined,
	},
	rimProtection: {
		good: (e, pid) =>
			isBlk(e) && e.pid === pid
				? { w: atRim(e) ? 3 : 1.5, word: "Block" }
				: undefined,
		bad: (e, pid, _near, finish) =>
			onHim(e, pid)
				? {
						w: finish(e) === "poster" ? 4 : dunked(finish(e)) ? 3 : 1.5,
						word: "Scored on at the rim",
					}
				: undefined,
	},
	perimeter: {
		good: (e, pid, near) =>
			e.pid !== pid
				? undefined
				: e.type === "stl"
					? {
							w:
								2 +
								(near.after?.pid === pid && near.after.type.startsWith("fga")
									? 1.5
									: 0),
							word: "Steal",
						}
					: e.type === "blkTp"
						? { w: 3, word: "Blocked three" }
						: undefined,
		// (His man past him on his own.)
		bad: (e, pid, _near, finish) =>
			onHim(e, pid) && typeof e.pidAst !== "number"
				? { w: dunked(finish(e)) ? 2.5 : 2, word: "Beaten off the dribble" }
				: undefined,
	},
	athleticism: {
		good: (e, pid, _near, finish) => {
			if (e.pid !== pid) {
				return undefined;
			}
			if (isBlk(e) && atRim(e)) {
				return { w: 2, word: "Block" };
			}
			if (!made(e)) {
				return undefined;
			}
			const f = finish(e);
			return dunked(f)
				? { w: (f === "poster" ? 5 : 3) + andOne(e), word: makeWord(e, f) }
				: /^fg(PutBack|TipIn)/.test(e.type)
					? { w: 1.5, word: makeWord(e, f) }
					: undefined;
		},
		bad: undefined,
	},
};

const isPlayLine = (e: any): e is Line =>
	typeof e?.type === "string" &&
	e.type !== "init" &&
	e.type !== "stat" &&
	e.type !== "timeouts" &&
	e.type !== "sub" &&
	e.type !== "injury";

// THE SHOTS THESE MEN HAD A HAND IN (took, set up, blocked or were the man
// on), each with how it came out: all of the game a tape needs the shot spots
// of (see shotSpots.ts), which are most of the price of one.
export const shotLinesOf = (
	events: readonly any[],
	pids: ReadonlySet<number>,
): any[] => {
	const lines = events.filter(isPlayLine);
	const out: any[] = [];
	for (let i = 0; i + 1 < lines.length; i++) {
		const e = lines[i]!;
		const next = lines[i + 1]!;
		if (
			e.type.startsWith("fga") &&
			[e.pid, next.pid, next.pidAst, next.pidDefense].some(
				(pid) => pid !== undefined && pids.has(pid),
			)
		) {
			out.push(e, next);
			i += 1;
		}
	}
	return out;
};

// The other examples as good as it told apart, always the same way.
const jitter = (gid: number, k: number) =>
	(Math.imul(gid + 1, 2654435761) ^ Math.imul(k + 1, 1597334677)) >>> 0;

// A game out of reach late: the benches, not a report's tape.
const GARBAGE_LEAD = 22;
const GARBAGE_CLOCK = 8 * 60;

export type ScoutPick = {
	k: number;
	w: number;
	pid: number;
	t: 0 | 1;
	trait: ScoutTrait;
	good: boolean;
	word: string;
	period: number;
	clock: number;
};

// THE GAME'S EXAMPLES of what each prospect's report is about, the best
// TAPE_PLAYS_A_GAME of each trait - a play shows one thing about a man, the
// first of his traits (biggest first) it is the best example left of.
export const pickScoutPlays = (
	events: readonly any[],
	wants: readonly ScoutWants[],
	{
		gid,
		gender = "male",
		numPeriods = 2,
		stakes = 0,
	}: {
		gid: number;
		gender?: "male" | "female";
		numPeriods?: number;
		// What the night was: a ranked opponent, the national tournament.
		stakes?: number;
	},
): ScoutPick[] => {
	const lines: number[] = [];
	events.forEach((e, k) => {
		if (isPlayLine(e)) {
			lines.push(k);
		}
	});
	const found: ScoutPick[] = [];
	const finishes = new Map<Line, ReturnType<typeof finishOf>>();
	const finish: FinishOf = (e) => {
		if (!finishes.has(e)) {
			finishes.set(e, finishOf(e, gid, gender));
		}
		return finishes.get(e);
	};
	const score: [number, number] = [0, 0];
	let from = 0;
	let period = 1;
	for (const [n, k] of lines.entries()) {
		for (; from < k; from++) {
			const s = events[from];
			if (s?.type === "stat" && s.s === "pts" && (s.t === 0 || s.t === 1)) {
				score[s.t as 0 | 1] += s.amt;
			}
		}
		const e = events[k] as Line;
		if (e.type === "period" || e.type === "overtime") {
			period = e.period ?? period;
			continue;
		}
		if (typeof e.clock !== "number") {
			continue;
		}
		if (
			period >= numPeriods &&
			e.clock < GARBAGE_CLOCK &&
			Math.abs(score[0] - score[1]) >= GARBAGE_LEAD
		) {
			continue;
		}
		const near: Near = {
			before: events[lines[n - 1]!],
			after: events[lines[n + 1]!],
		};
		for (const want of wants) {
			for (const [good, traits] of [
				[true, want.strengths],
				[false, want.weaknesses],
			] as const) {
				for (const trait of traits) {
					const read = READERS[trait][good ? "good" : "bad"]?.(
						e,
						want.pid,
						near,
						finish,
					);
					if (read) {
						found.push({
							k,
							w: read.w + stakes + jitter(gid, k) / 2 ** 32,
							pid: want.pid,
							t: want.t,
							trait,
							good,
							word: read.word,
							period,
							clock: e.clock,
						});
					}
				}
			}
		}
	}
	const out: ScoutPick[] = [];
	for (const want of wants) {
		const mine = found.filter((p) => p.pid === want.pid);
		const used = new Set<number>();
		for (const [good, traits] of [
			[true, want.strengths],
			[false, want.weaknesses],
		] as const) {
			for (const trait of traits) {
				const best = pickExamples(
					mine.filter(
						(p) => p.trait === trait && p.good === good && !used.has(p.k),
					),
					TAPE_PLAYS_A_GAME,
					(p) => p,
				);
				for (const p of best) {
					used.add(p.k);
					out.push(p);
				}
			}
		}
	}
	return out;
};

// THE BEST OF THEM, `most` at the most, as an editor picks: each more of the
// same worth a little less than something else he does.
const SAME_W = 0.75;
export const pickExamples = <T>(
	from: readonly T[],
	most: number,
	playOf: (x: T) => { w: number; word: string },
): T[] => {
	const left = [...from];
	const out: T[] = [];
	const seen = new Map<string, number>();
	while (left.length > 0 && out.length < most) {
		let best = 0;
		let bestW = -Infinity;
		for (const [i, x] of left.entries()) {
			const { w, word } = playOf(x);
			const now = w - SAME_W * (seen.get(word) ?? 0);
			if (now > bestW) {
				best = i;
				bestW = now;
			}
		}
		const [x] = left.splice(best, 1);
		out.push(x!);
		const { word } = playOf(x!);
		seen.set(word, (seen.get(word) ?? 0) + 1);
	}
	return out;
};

// The lines shown with a play: a recap's (clipLines) - and off a miss, who
// came up with it.
const linesFor = (events: any[], k: number) => {
	const lines = clipLines(events, k);
	if (events[k].type.startsWith("miss")) {
		for (let i = k + 1; i < events.length; i++) {
			if (isPlayLine(events[i])) {
				if (events[i].type === "drb" || events[i].type === "orb") {
					lines.push(i);
				}
				break;
			}
		}
	}
	return lines;
};

// Those plays cut out of the game (see recapReel.ts's cutReel).
export const cutScoutTape = (
	events: any[],
	picks: readonly ScoutPick[],
): ScoutTape => {
	const keep = new Set<number>();
	const linesOf = new Map<number, number[]>();
	for (const { k } of picks) {
		if (!linesOf.has(k)) {
			const lines = linesFor(events, k);
			linesOf.set(k, lines);
			for (const i of lines) {
				keep.add(i);
			}
		}
	}
	const cut = cutReel(events, keep);
	return {
		events: cut.events,
		plays: [...picks]
			.sort((a, b) => a.k - b.k)
			.map(({ k, ...pick }) => {
				const lines = linesOf.get(k)!;
				return {
					...pick,
					w: Math.round(pick.w * 100) / 100,
					i: cut.map.get(k)!,
					from: cut.map.get(lines[0]!)!,
					to: cut.map.get(lines.at(-1)!)! + 1,
				};
			}),
	};
};
