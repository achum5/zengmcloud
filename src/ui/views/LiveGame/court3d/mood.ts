import type { TeamDay, TeamDayLast } from "../../../../common/teamDay.ts";
import { sideWith } from "./crewSide.ts";
import type { CourtTimeline } from "./director.ts";
import type { Side } from "./geometry.ts";
import type { DraftMood } from "./draftStage.ts";
import { feltAt } from "./outburst.ts";
import { clipFrom } from "./withinShot.ts";
import { isFinal } from "./scoreBug.ts";
import { hash01 } from "./hash01.ts";

// HOW HE FEELS (see acting.ts for what of it shows, on his face, in his
// shoulders, in where he looks). Two things of it, as those who study it
// have it: how good it is, and how worked up he is about it - elated is
// good and worked up, relieved good and calm, a man beaten at the buzzer
// bad and worked up, beaten by thirty bad and flat, a man waiting on his
// name neither, and worked up. And tears near, whichever they are.
//
// It comes from what really happened: the score as it stands and how it got
// there, the last game and the ones before it, where he went in the draft.
// And no two men show it alike (see ownMood).
export type Mood = {
	// -1 (beaten) to 1 (elated).
	joy: number;
	// 0 (flat, calm) to 1 (as worked up as he gets).
	fire: number;
	// Tears near (0 to 1).
	soft: number;
};
export const mood = (joy: number, fire: number, soft = 0): Mood => ({
	joy: Math.max(-1, Math.min(1, joy)),
	fire: Math.max(0, Math.min(1, fire)),
	soft: Math.max(0, Math.min(1, soft)),
});
const clamp01 = (v: number) => (v <= 0 ? 0 : v >= 1 ? 1 : v);

// HIS OWN WAY WITH IT, the same all his life: how much of it he lets show
// (this much, at the least and the most), and whether losing makes him
// quiet or sour (so much more or less worked up, beaten). `into` filled.
const SHOWS = [0.62, 1.22] as const;
const TEMPER = 0.3;
export const ownMood = (pid: number, m: Mood, into: Mood): Mood => {
	const k = SHOWS[0] + (SHOWS[1] - SHOWS[0]) * hash01(pid, 601);
	const sour = (hash01(pid, 602) * 2 - 1) * TEMPER;
	into.joy = Math.max(-1, Math.min(1, m.joy * k));
	into.fire = clamp01(m.fire + (m.joy < 0 ? -m.joy * sour : 0));
	into.soft = clamp01(m.soft * k * (0.7 + 0.6 * hash01(pid, 603)));
	return into;
};

// ---- a game ----------------------------------------------------------------

// WHAT A RESULT DOES TO A TEAM, won or lost by so many, how much of it hung
// on it (0 a night in the season, 1 the title): the closer it was and the
// more it was for, the more it is felt - and close, worked up; a rout, not.
const CLOSE = 12;
export const resultMood = (
	won: boolean,
	by: number,
	stake: number,
	// How far behind the winners were at the worst of it (points): a game
	// taken back, or let go.
	back = 0,
): Mood => {
	const close = clamp01(1 - (by - 1) / CLOSE);
	const turned = clamp01((back - 8) / 12);
	return won
		? mood(
				0.5 + 0.2 * close + 0.35 * stake + 0.12 * turned,
				0.16 + 0.44 * close + 0.35 * stake + 0.15 * turned,
			)
		: mood(
				-(0.5 + 0.18 * close + 0.4 * stake + 0.12 * turned),
				0.1 + 0.32 * close - 0.12 * stake + 0.12 * turned,
				0.75 * stake * stake,
			);
};

// THE GAME AS IT STANDS (see director.ts CourtTimeline's `board`): each
// side's mood - over a break, by how far up or down it is and which way it
// has been going; the final horn gone, by the result - at its height as it
// goes, easing off as it sinks in.
const RUN_SECS = 180;
const SINKS_MS = 24_000;
const PERIOD_SECS = 720;
export type Board = [number, number, number, number, number][];
// (Into one of the same each frame: every man of a side asks for his.)
const now: [Mood, Mood] = [mood(0, 0), mood(0, 0)];
// (How far behind each side was at the worst of it, a line at a time: kept
// with the board, for a game goes on.)
type Worst = {
	n: number;
	most: [number, number];
	// How it left each side, how much hung on it so much (see resultMood).
	end?: { stake: number; moods: [Mood, Mood] };
};
const worsts = new WeakMap<Board, Worst>();
const worstOf = (board: Board): Worst => {
	let w = worsts.get(board);
	if (!w || w.n > board.length) {
		w = { n: 0, most: [0, 0] };
		worsts.set(board, w);
	}
	for (; w.n < board.length; w.n++) {
		const [, a, b] = board[w.n]!;
		w.most[0] = Math.max(w.most[0], b - a);
		w.most[1] = Math.max(w.most[1], a - b);
	}
	return w;
};
const lineAt = (board: Board, t: number): number => {
	let lo = 0;
	let hi = board.length - 1;
	let at = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (board[mid]![0] <= t) {
			at = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return at;
};
const into = (m: Mood, joy: number, fire: number, soft: number) => {
	m.joy = Math.max(-1, Math.min(1, joy));
	m.fire = clamp01(fire);
	m.soft = clamp01(soft);
};
export const gameMoods = (
	tl: Pick<CourtTimeline, "beats" | "board">,
	t: number,
	// How much hangs on it, should each side win it (see stakesFelt).
	stake: readonly [number, number] = [0, 0],
): readonly [Mood, Mood] | undefined => {
	const board = tl.board;
	const k = board ? lineAt(board, t) : -1;
	if (!board || k < 0) {
		return undefined;
	}
	const [, a, b, period, left] = board[k]!;
	if (isFinal(tl, t)) {
		// (The last line of it: what the horn left.)
		const [, x, y] = board.at(-1)!;
		const won: Side = x > y ? 0 : 1;
		const by = Math.abs(x - y);
		const w = worstOf(board);
		if (w.end?.stake !== stake[won]) {
			const its = (side: Side) =>
				resultMood(side === won, by, stake[won], w.most[won]);
			w.end = { stake: stake[won], moods: [its(0), its(1)] };
		}
		const over = tl.beats.findLast((q) => q.type === "gameOver");
		const since = Math.max(0, t - (over?.actionStart ?? t));
		const height = Math.exp(-since / SINKS_MS);
		for (const side of [0, 1] as const) {
			const m = w.end.moods[side];
			into(
				now[side],
				m.joy * (0.78 + 0.22 * height),
				m.fire * (0.45 + 0.7 * height),
				m.soft,
			);
		}
		return now;
	}
	// (Which way it has been going, the last few minutes of it.)
	let j = k;
	while (j > 0) {
		const [, , , p, l] = board[j - 1]!;
		if ((period - p) * PERIOD_SECS + l - left > RUN_SECS) {
			break;
		}
		j--;
	}
	const up = a - b;
	const run = up - (board[j]![1] - board[j]![2]);
	// (Late and close, all of them wound up: from the fourth on.)
	const late =
		period >= 4
			? clamp01(1 - left / 420) * clamp01(1.4 - Math.abs(up) / 10)
			: 0;
	const wants = Math.max(stake[0], stake[1]);
	for (const side of [0, 1] as const) {
		const sg = side === 0 ? 1 : -1;
		const stand = Math.max(-1, Math.min(1, (sg * up) / 24));
		const going = Math.max(-1, Math.min(1, (sg * run) / 12));
		into(
			now[side],
			0.38 * stand + 0.4 * going,
			0.3 + 0.22 * Math.abs(going) + 0.45 * late + 0.15 * wants,
			0,
		);
	}
	return now;
};

// What hangs on a playoff game, should each side win it: a series, a title -
// felt by the one that takes it and the one it is taken from alike.
export const stakesFelt = (
	s:
		| { won: readonly [number, number]; toWin: number; finals: boolean }
		| undefined,
): readonly [number, number] => {
	if (!s) {
		return [0, 0];
	}
	const felt = (won: number) =>
		won + 1 >= s.toWin ? (s.finals ? 1 : 0.6) : s.finals ? 0.4 : 0.25;
	return [felt(s.won[0]), felt(s.won[1])];
};

// HIS COACH, of the same: he gives less of the good of it away, and has
// more on his mind.
export const coachMood = (m: Mood, out: Mood): Mood => {
	into(
		out,
		m.joy > 0 ? m.joy * 0.65 : m.joy * 0.85,
		m.fire + 0.1 + (m.joy < 0 ? -0.25 * m.joy : 0),
		m.soft * 0.4,
	);
	return out;
};

// THE FLOOR'S, each frame: the game as it stands told it, how anybody on it
// feels asked of it - his side's own, a coach's his way; nobody else's (the
// officials, the table: neither side's).
//
// (What has just happened to him, over all that, for a while: the man who hit
// the shot that made them call it, and the one who threw it away. See
// outburst.ts.)
const OWN = { most: 0.85, holds: 2500, fades: 9000 } as const;
type Floor = Pick<CourtTimeline, "beats" | "board"> &
	Partial<Pick<CourtTimeline, "tracks" | "clips">>;
export const makeFloorMoods = () => {
	const his: Mood = mood(0, 0);
	let sides: readonly [Mood, Mood] | undefined;
	let on: Floor | undefined;
	let at = 0;
	const feels = (st: { pid: number; team: Side }): Mood | undefined => {
		if (st.pid >= 0) {
			const theirs = sides?.[st.team];
			const felt = on?.tracks?.get(st.pid)?.felt;
			const f = felt && feltAt(felt, at, OWN.holds + OWN.fades);
			if (!theirs || !f || f.t0 < clipFrom(on?.clips, at)) {
				return theirs;
			}
			const k = OWN.most * clamp01(1 - (at - f.t1 - OWN.holds) / OWN.fades);
			into(
				his,
				theirs.joy + (f.joy - theirs.joy) * k,
				theirs.fire + (f.fire - theirs.fire) * k,
				theirs.soft,
			);
			return his;
		}
		const side = sideWith(st.pid);
		return side === undefined || !sides
			? undefined
			: coachMood(sides[side], his);
	};
	return (tl: Floor, t: number, stake: readonly [number, number]) => {
		sides = gameMoods(tl, t, stake);
		on = tl;
		at = t;
		return feels;
	};
};

// ---- the team's day --------------------------------------------------------

// WHAT IS ON THEIR MINDS THERE, whatever the last game did; and how much of
// that is still with them.
const DAY: Partial<Record<TeamDay["kind"], { is: Mood; last: number }>> = {
	postgame: { is: mood(0, 0.05), last: 1 },
	plane: { is: mood(0.04, 0), last: 0.85 },
	lockerRoom: { is: mood(0.04, 0.42), last: 0.25 },
	shootaround: { is: mood(0.14, 0.25), last: 0.3 },
	practice: { is: mood(0.1, 0.32), last: 0.4 },
	recovery: { is: mood(0.16, 0), last: 0.35 },
	allStarBreak: { is: mood(0.38, 0.1), last: 0 },
	trainingCamp: { is: mood(0.32, 0.35), last: 0 },
	workouts: { is: mood(0.12, 0.3), last: 0 },
	champions: { is: mood(0.86, 0.45), last: 0 },
	// (The season over, the morning after; and gone home.)
	exitInterviews: { is: mood(-0.55, 0.05, 0.15), last: 0.25 },
	seasonOver: { is: mood(-0.12, 0), last: 0.1 },
	tradeDeadline: { is: mood(0, 0.6), last: 0 },
	draftLottery: { is: mood(0.04, 0.7), last: 0 },
	draft: { is: mood(0.14, 0.5), last: 0 },
	freeAgency: { is: mood(0.1, 0.5), last: 0 },
};
// (Each one running the same way as the last adds to it, up to so many.)
const STREAK = 0.035;
const STREAKS = 6;
export const lastMood = (last: TeamDayLast | undefined): Mood => {
	if (!last) {
		return mood(0, 0);
	}
	if (last.by === 0) {
		return mood(-0.1, 0.1);
	}
	const m = resultMood(
		last.won,
		last.by,
		last.clinched ? 0.75 : last.playoffs ? 0.3 : 0,
	);
	const more = STREAK * Math.min(STREAKS, Math.max(0, last.streak - 1));
	return mood(m.joy + (last.won ? more : -more), m.fire, m.soft);
};
export const dayMood = (day: Pick<TeamDay, "kind" | "last">): Mood => {
	const its = DAY[day.kind];
	if (!its) {
		return mood(0, 0.1);
	}
	const last = lastMood(day.last);
	// (A playoff game to come: more on their minds.)
	const tense = day.last?.playoffs && its.is.fire > 0 ? 0.15 : 0;
	return mood(
		its.is.joy + last.joy * its.last,
		its.is.fire + tense + last.fire * its.last,
		its.is.soft + last.soft * its.last,
	);
};
// (Hurt, he is with them, and not.)
export const hurtMood = (m: Mood): Mood =>
	mood(m.joy * 0.8 - 0.15, m.fire * 0.6, m.soft);

// ---- draft night -----------------------------------------------------------

// Waiting on it; and as it hits him (see draftStage.ts DraftMood).
export const WAITING = mood(-0.04, 0.72);
export const PICKED: Record<DraftMood, Mood> = {
	composed: mood(0.62, 0.2),
	overcome: mood(0.5, 0.25, 1),
	overjoyed: mood(1, 0.8, 0.1),
	firedUp: mood(0.8, 1),
	faith: mood(0.7, 0.3, 0.6),
	stunned: mood(0.6, 0.5, 0.35),
	relieved: mood(0.66, 0.12, 0.3),
};
// Up there, the cap on: all of them.
export const MADE_IT = mood(0.85, 0.4, 0.2);
// Those at his table with him, waiting and then.
export const KIN_WAITING = mood(0.04, 0.55);
export const KIN_PICKED = mood(0.88, 0.5, 0.75);
// The other tables, their own names not read yet.
export const ROOM_GLAD = mood(0.3, 0.3);
export const HOST = mood(0.35, 0.1);

// ---- a press conference ----------------------------------------------------

// A man who picked the place, and one sent to it; those who got him.
export const SIGNED = mood(0.66, 0.3);
export const TRADED = mood(0.32, 0.25);
export const GOT_HIM = mood(0.5, 0.2);
