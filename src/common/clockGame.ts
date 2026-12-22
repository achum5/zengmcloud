import { parseCourt3DSpeed, type Court3DSpeed } from "./court3dSpeeds.ts";
import { formatClock } from "./formatClock.ts";
import { getPeriodName } from "./getPeriodName.ts";
import type { Game, LiveScore } from "./types.ts";

// A GAME PLAYED OUT BY THE LEAGUE'S CLOCK.
//
// Under auto play's real clock (leagueClock.ts) a game is simmed whole at its
// tip, and then shown live for as long as a game takes: this says where it is
// at any moment. All of it comes from the game's own row - when it tipped and
// how long a minute of the clock takes (Game.onClock), and when things
// happened in it (Game.scoring, Game.periodEnds) - and the time, so every
// device has the same game at the same point, whether it was here at the tip,
// came in halfway or slept through half of it, with nothing sent to keep
// them together.

// Minutes on the league's clock. An NBA game's 48 take about two and a
// quarter hours: 2.4 each, and the breaks.
const PER_GAME_MINUTE = 2.4;
const BREAK = 2.5;
const HALFTIME = 15;

type ClockRow = Pick<Game, "onClock" | "periodEnds" | "scoring" | "numPeriods">;

export type ClockGame = {
	tipAt: number;
	// When its live part is over (ms), and everything about it may show.
	endsAt: number;
	// How long a minute of the league's clock takes.
	msPerMinute: number;
	// How fast its 3D picture plays: quicker, and there is time for more of its
	// plays.
	speed: Court3DSpeed;
	numPeriods: number;
	// Each period: when it starts and ends (ms), and in seconds of game played.
	periods: { startsAt: number; endsAt: number; from: number; to: number }[];
	scoring: readonly number[];
};

const REGULATION = [1, 2, 3, 4].map((period) => period * 12 * 60);

// Undefined for a game that wasn't simmed by the clock.
export const clockGame = (row: ClockRow): ClockGame | undefined => {
	if (!row.onClock) {
		return undefined;
	}
	const { tipAt, msPerMinute, speed3d } = row.onClock;
	const numPeriods = row.numPeriods ?? 4;
	// (A game that kept no times takes as long as any other.)
	const ends = row.periodEnds?.length ? row.periodEnds : REGULATION;
	const periods: ClockGame["periods"] = [];
	let at = 0;
	let from = 0;
	for (const [i, to] of ends.entries()) {
		if (i > 0) {
			at += i * 2 === numPeriods ? HALFTIME : BREAK;
		}
		const startsAt = tipAt + at * msPerMinute;
		at += (Math.max(0, to - from) / 60) * PER_GAME_MINUTE;
		periods.push({ startsAt, endsAt: tipAt + at * msPerMinute, from, to });
		from = to;
	}
	return {
		tipAt,
		endsAt: Math.ceil(tipAt + at * msPerMinute),
		msPerMinute,
		speed: parseCourt3DSpeed(speed3d),
		numPeriods,
		periods,
		scoring: row.scoring ?? [],
	};
};

// THE PICTURE TO WATCH ONE IN (MpLiveBroadcast.view). The 3D court plays a
// twelve-minute period out in ten or eleven, a line of it at a time. A league
// day squeezed into an hour has no time for that: its biggest plays instead,
// each as the clock gets to it (court3d/clockReel.ts). (Played faster, it
// takes that much less.)
//
// The line between them is where the reel would begin to be slower than life:
// a day of two and a quarter hours or so, at 1x. (On shorter ones than that
// the whole game gets further and further behind the clock: by minutes, at an
// hour and a half.)
const COURT_3D_MS_PER_MINUTE = 25_000;
export const CLOCK_REEL_VIEW = "reel";
export const clockGameView = ({
	msPerMinute,
	speed,
}: Pick<ClockGame, "msPerMinute" | "speed">) =>
	msPerMinute * speed >= COURT_3D_MS_PER_MINUTE ? "3d" : CLOCK_REEL_VIEW;

export const clockGameLive = (game: ClockGame, now: number) =>
	now < game.endsAt;

// Where the game is: the period (from 0), and the whole seconds of game
// played. On a break it's the end of the period before.
export const clockGameAt = (game: ClockGame, now: number) => {
	let period = 0;
	while (
		period + 1 < game.periods.length &&
		now >= game.periods[period + 1]!.startsAt
	) {
		period += 1;
	}
	const { startsAt, endsAt, from, to } = game.periods[period]!;
	const through =
		endsAt > startsAt
			? Math.min(1, Math.max(0, (now - startsAt) / (endsAt - startsAt)))
			: 1;
	return { period, played: Math.floor(from + through * (to - from)) };
};

// And the moment it gets somewhere (ms): so many seconds of game played, in
// that period.
export const clockGameWhen = (
	game: ClockGame,
	{ period, at }: { period: number; at: number },
) => {
	const { startsAt, endsAt, from, to } = game.periods[period]!;
	return to > from
		? startsAt + ((at - from) / (to - from)) * (endsAt - startsAt)
		: startsAt;
};

// The score as it stands, as a live game's screen has it. untimedFrom: the
// seconds of game played from which there's no clock to show (elamFrom).
export const clockGameScore = (
	game: ClockGame,
	now: number,
	untimedFrom = Infinity,
): LiveScore => {
	const { period, played } = clockGameAt(game, now);
	const pts: [number, number] = [0, 0];
	for (let i = 0; i + 2 < game.scoring.length; i += 3) {
		if (game.scoring[i]! > played) {
			break;
		}
		pts[game.scoring[i + 1] === 1 ? 1 : 0] += game.scoring[i + 2]!;
	}
	const overtime = period + 1 - game.numPeriods;
	const left = game.periods[period]!.to - played;
	return {
		pts,
		q:
			overtime > 0
				? overtime === 1
					? "OT"
					: `${overtime}OT`
				: `${getPeriodName(game.numPeriods, true)}${period + 1}`,
		clock: left > 0 && played >= untimedFrom ? "" : formatClock(left),
	};
};

// Seconds of game played at which an Elam ending turns the clock off.
export const elamFrom = (
	game: ClockGame,
	{
		quarterLength,
		elamMinutes,
		elamOvertime,
	}: { quarterLength: number; elamMinutes: number; elamOvertime: boolean },
) =>
	elamOvertime
		? (game.periods[game.numPeriods]?.from ?? Infinity)
		: (game.periods[game.numPeriods - 1]?.from ?? Infinity) +
			Math.max(0, quarterLength - elamMinutes) * 60;

// FOR WHOEVER IS WATCHING ONE: where each line of its play-by-play falls. A
// live game's page plays the events up to a cursor (how many it has gone
// through), a line of play-by-play at a time.
export type ClockGameLine = { period: number; at: number; cursor: number };

type PlayByPlayEvent = {
	type: string;
	// Seconds left in the period.
	clock?: number;
	// type "stat"
	s?: string;
	amt?: number;
	silent?: boolean;
};

// What goes by without a line of its own (processLiveGameEvents).
const makesNoLine = (event: PlayByPlayEvent) =>
	event.type === "stat" ||
	event.type === "timeouts" ||
	event.type === "init" ||
	(event.type === "sub" && event.silent === true);

export const clockGameLines = (
	game: ClockGame,
	events: readonly PlayByPlayEvent[],
): ClockGameLine[] => {
	const lines: ClockGameLine[] = [];
	let period = 0;
	let periodLength: number | undefined;
	let at = 0;
	// The points scored so far, to place what an Elam ending gives no time to
	// by the scores around it.
	let pts = 0;
	let scores = 0;
	let scoresPts = 0;
	for (const [i, event] of events.entries()) {
		if (event.type === "stat" && event.s === "pts") {
			pts += event.amt ?? 0;
		}
		if (
			(event.type === "period" || event.type === "overtime") &&
			period + 1 < game.periods.length
		) {
			period += 1;
			periodLength = undefined;
			at = game.periods[period]!.from;
		}
		while (scoresPts < pts && scores + 2 < game.scoring.length) {
			scoresPts += game.scoring[scores + 2]!;
			scores += 3;
		}
		if (typeof event.clock === "number" && Number.isFinite(event.clock)) {
			periodLength ??= event.clock;
			at = Math.max(
				at,
				Math.round(game.periods[period]!.from + periodLength - event.clock),
			);
		} else if (event.type === "gameOver") {
			at = Infinity;
		} else if (scores > 0) {
			at = Math.max(at, game.scoring[scores - 3]!);
		}
		at = Math.min(at, game.periods[period]!.to);
		if (!makesNoLine(event)) {
			lines.push({ period, at, cursor: i + 1 });
		}
	}
	return lines;
};

export const clockGameCursor = (
	game: ClockGame,
	lines: readonly ClockGameLine[],
	now: number,
) => {
	if (!clockGameLive(game, now)) {
		return lines.at(-1)?.cursor ?? 0;
	}
	const { period, played } = clockGameAt(game, now);
	let cursor = 0;
	for (const line of lines) {
		if (line.period > period || (line.period === period && line.at > played)) {
			break;
		}
		cursor = line.cursor;
	}
	return cursor;
};
