import { periodOfShort } from "./getPeriodName.ts";
import type { LiveGameFacts, MpLiveGame } from "./types.ts";

// WHICH OF THE GAMES ON NOW TO BE WATCHING. The Live Games page has one
// picture and a night of games: this says when it moves, and where to.
//
// All it goes by is what each game's score and clock already say
// (common/liveFacts.ts): it never knows that something is about to happen,
// so a cut never gives anything away.
//
// What makes a game worth watching is how much is riding on it from here: how
// far the next three points would move who wins it (LiveGameFacts.swing).
// That is next to nothing in a blowout, a seventh or so at any tip, and most
// of a game in the last minute of a close one - so close finishes come first
// without a rule that says so. On top of it, a run, a comeback, the lead going
// back and forth, and a man having a big night. (All but the last only for as
// much as is riding on it: none of them saves a game long decided.)

// A game nobody can say that of (no times kept, an Elam ending's clock off):
// about what a close one early on has.
const SWING_UNKNOWN = 0.12;
// A run's lead, per point.
const RUN_W = 0.01;
// Ahead by this much, more of it is a rout.
const RUN_AHEAD = 10;
// Points taken back of the biggest lead there's been, each past this many.
const BACK_FROM = 10;
const BACK_W = 0.01;
const LEAD_CHANGE_W = 0.005;
// A man's points past this many, each.
const BIG_NIGHT = 35;
const BIG_NIGHT_W = 0.02;
// On a break; held up on the screen of whoever is playing it.
const BREAK_SHARE = 0.25;
const HELD_UP_SHARE = 0.05;
// This device's own team's game.
const OWN_SHARE = 1.25;

export const onBreak = (game: MpLiveGame) =>
	/^[.0:]+$/.test(game.score?.clock.trim() || "-");

// What there is in a game to watch, wherever it's at and whoever's it is.
const worthOf = ({ score, facts }: MpLiveGame): number => {
	const swing = facts?.swing ?? SWING_UNKNOWN;
	const run = facts?.run;
	const lead = facts?.biggestLead;
	const most = Math.max(
		0,
		...(facts?.leaders.flat().map((man) => man.pts) ?? []),
	);
	const margin = score ? score.pts[0] - score.pts[1] : 0;
	// (A run that only makes a big lead bigger: not for those points of it.)
	const ran = run
		? run.pts[0] -
			run.pts[1] -
			Math.max(0, (run.side === 0 ? margin : -margin) - RUN_AHEAD)
		: 0;
	// How much of the biggest lead has been taken back.
	const back = lead ? lead.by - (lead.side === 0 ? margin : -margin) : 0;
	return (
		swing +
		Math.min(swing, RUN_W * Math.max(0, ran)) +
		Math.min(swing / 2, BACK_W * Math.max(0, back - BACK_FROM)) +
		Math.min(swing / 2, LEAD_CHANGE_W * (facts?.leadChanges ?? 0)) +
		BIG_NIGHT_W * Math.max(0, most - BIG_NIGHT)
	);
};

// (`own`: this device's own team's game.)
export const heatOf = (game: MpLiveGame, own = false): number =>
	worthOf(game) *
	(onBreak(game) ? BREAK_SHARE : 1) *
	(game.paused || game.stalled || game.gameOver ? HELD_UP_SHARE : 1) *
	(own ? OWN_SHARE : 1);

// HOW EXCITING A GAME IS RIGHT NOW, 0 to 100, as it's shown: the same worth
// the picture goes by, so the game it goes to is the one that says the most.
// An even game early on is in the 30s, one long decided near 0, the last
// minute of a close one in the 90s. Undefined: nothing kept to say it from.
const EXCITEMENT_RISE = 3.2;
export const excitementOf = (game: MpLiveGame): number | undefined =>
	game.facts && !game.gameOver
		? Math.round(100 * (1 - Math.exp(-EXCITEMENT_RISE * worthOf(game))))
		: undefined;

// THE CUTS. A game stays on for a while, and another has to be worth clearly
// more to take its place; one on for long enough gives way to its equals, so
// that on an ordinary night, all of it is seen. A finish somewhere else worth
// far more than what's on is gone to almost at once.
const STAY_MS = 20_000;
const STAY_LEAST_MS = 8000;
const FAR_MORE = 2.5;
// (At a break: the horn, and on.)
const STAY_BREAK_MS = 5000;
const MORE = 1.25;
// It tires from here to here, down to this share of what it's worth.
const TIRES_FROM_MS = 40_000;
const TIRES_TO_MS = 150_000;
const TIRED = 0.55;
// One left has less to it than one not seen yet, coming back to all of what
// it's worth over this long.
const LEFT_SHARE = 0.75;
const LEFT_MS = 4 * 60_000;
// Over: its last play, and the final, before going on.
const FINAL_MS = 8000;
// One that wouldn't load (its plays aren't in the room yet) is let be.
const FAILED_MS = 10_000;

export const createLiveDirector = () => {
	let on: { gid: number; since: number } | undefined;
	let endedAt: number | undefined;
	const leftAt = new Map<number, number>();
	const failedAt = new Map<number, number>();
	return {
		// On this one from now.
		cut: (gid: number, now: number) => {
			if (on?.gid === gid) {
				return;
			}
			if (on) {
				leftAt.set(on.gid, now);
			}
			on = { gid, since: now };
			endedAt = undefined;
		},
		failed: (gid: number, now: number) => {
			failedAt.set(gid, now);
			if (on?.gid === gid) {
				on = undefined;
			}
		},
		// The one to go to now, of those live. Undefined: stay. (`stay`: the one
		// on was picked, and is watched to its end.)
		next: (
			games: readonly { gid: number; heat: number; onBreak?: boolean }[],
			now: number,
			stay = false,
		): number | undefined => {
			const here = games.find((game) => game.gid === on?.gid);
			const best = games
				.filter(
					({ gid }) =>
						gid !== on?.gid &&
						now - (failedAt.get(gid) ?? -Infinity) >= FAILED_MS,
				)
				.map(({ gid, heat }) => {
					const left = leftAt.get(gid) ?? -Infinity;
					const back = Math.min(1, (now - left) / LEFT_MS);
					return {
						gid,
						left,
						heat: heat * (LEFT_SHARE + (1 - LEFT_SHARE) * back),
					};
				})
				.sort((a, b) => b.heat - a.heat || a.left - b.left || a.gid - b.gid)[0];
			if (!on) {
				return best?.gid;
			}
			if (!here) {
				endedAt ??= now;
				return now - endedAt >= FINAL_MS ? best?.gid : undefined;
			}
			endedAt = undefined;
			if (!best || stay) {
				return undefined;
			}
			const onFor = now - on.since;
			const tired =
				1 -
				(1 - TIRED) *
					Math.min(
						1,
						Math.max(0, onFor - TIRES_FROM_MS) / (TIRES_TO_MS - TIRES_FROM_MS),
					);
			const worth = here.heat * tired;
			const least = here.onBreak
				? STAY_BREAK_MS
				: best.heat > worth * FAR_MORE
					? STAY_LEAST_MS
					: STAY_MS;
			return onFor >= least && best.heat > worth * MORE ? best.gid : undefined;
		},
	};
};

// WHY IT'S WORTH A LOOK, in a few words: what there is to say of it that its
// score and clock don't already.
const LATE_S = 5 * 60;
const CLOSE = 3;
const COMEBACK = 15;
const COMEBACK_NOW = 6;
const BIG_LINE = 30;
const lastName = (name: string) => name.replace(/^\S+\s+/, "");

const secondsOf = (clock: string) => {
	const [a, b] = clock.split(":");
	return b === undefined ? Number(a) : 60 * Number(a) + Number(b);
};

export const liveStory = (
	{ score, facts }: Pick<MpLiveGame, "score" | "facts">,
	// Home then away.
	abbrevs: readonly [string, string],
): string | undefined => {
	if (!score || !facts) {
		return undefined;
	}
	const { pts, q, clock } = score;
	const { run, biggestLead, leaders } = facts;
	const margin = pts[0] - pts[1];
	const by = Math.abs(margin);
	const period = periodOfShort(q);
	const late =
		q.endsWith("OT") ||
		(period !== undefined &&
			period.period === period.numPeriods &&
			clock.trim() !== "" &&
			secondsOf(clock) <= LATE_S);
	if (late && by <= CLOSE) {
		return "One-possession game";
	}
	if (
		biggestLead &&
		biggestLead.by >= COMEBACK &&
		(biggestLead.side === 0 ? margin : -margin) <= COMEBACK_NOW
	) {
		return `${abbrevs[biggestLead.side === 0 ? 1 : 0]} back from ${biggestLead.by} down`;
	}
	const top = topScorer(leaders);
	if (top && top.pts >= BIG_LINE) {
		return `${lastName(top.name)} ${top.pts} points`;
	}
	if (run) {
		return `${abbrevs[run.side]} on ${run.pts[0]}-${run.pts[1]} run`;
	}
	return top ? `${lastName(top.name)} ${top.pts} points` : undefined;
};

const topScorer = (leaders: LiveGameFacts["leaders"]) => {
	const [home, away] = [leaders[0][0], leaders[1][0]];
	return home && away ? (away.pts > home.pts ? away : home) : (home ?? away);
};
