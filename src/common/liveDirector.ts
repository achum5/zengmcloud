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
const BREAK_SHARE = 0.5;
const HELD_UP_SHARE = 0.05;
// The better the two teams, the more there is to a game (MpLiveGame.quality):
// more than a tiebreak, but no more than a few points of excitement. Two
// teams winning 70% have an eighth more to theirs than two at .500, two
// winning 30% that much less. (A share of what's riding on it: a rout is one,
// whoever's in it.)
const QUALITY_W = 0.6;

export const onBreak = (game: MpLiveGame) =>
	/^[.0:]+$/.test(game.score?.clock.trim() || "-");

// What there is in a game to watch, wherever it's at and whoever's it is.
const worthOf = ({ score, facts, quality }: MpLiveGame): number => {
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
		(1 + QUALITY_W * ((quality ?? 0.5) - 0.5)) *
		(swing +
			Math.min(swing, RUN_W * Math.max(0, ran)) +
			Math.min(swing / 2, BACK_W * Math.max(0, back - BACK_FROM)) +
			Math.min(swing / 2, LEAD_CHANGE_W * (facts?.leadChanges ?? 0)) +
			BIG_NIGHT_W * Math.max(0, most - BIG_NIGHT))
	);
};

// HOW EXCITING A GAME IS RIGHT NOW, 0 to 100, as it's shown. An even game
// early on is in the 30s, one long decided near 0, the last minute of a close
// one in the 90s. Undefined: nothing kept to say it from.
const EXCITEMENT_RISE = 3.2;
const outOf100 = (game: MpLiveGame) =>
	Math.round(100 * (1 - Math.exp(-EXCITEMENT_RISE * worthOf(game))));
export const excitementOf = (game: MpLiveGame): number | undefined =>
	game.facts && !game.gameOver ? outOf100(game) : undefined;

// What there is to see in it this moment, for the picture: the number shown,
// but for a game with nothing going on in it just now.
export const heatOf = (game: MpLiveGame): number =>
	outOf100(game) *
	(onBreak(game) ? BREAK_SHARE : 1) *
	(game.paused || game.stalled || game.gameOver ? HELD_UP_SHARE : 1);

// THE ORDER THEY'RE LISTED IN: the most exciting first (those there's no
// saying of last, as they came). The numbers change by the second; the order
// only this often, so that it can be read and tapped - and not while somebody
// is at it (`busy`). At once when a game comes or goes.
const REORDER_MS = 10_000;

export const createLiveOrder = () => {
	let order: number[] = [];
	let key = "";
	let at = -Infinity;
	return (
		games: readonly MpLiveGame[],
		now: number,
		busy: () => boolean,
	): number[] => {
		const rated = games.map((game) => ({
			gid: game.gid,
			excitement: excitementOf(game) ?? -1,
		}));
		const newKey = rated
			.map(({ gid, excitement }) => `${gid}${excitement < 0 ? "?" : ""}`)
			.sort()
			.join();
		if (newKey !== key || (now - at >= REORDER_MS && !busy())) {
			key = newKey;
			at = now;
			order = rated
				.sort((a, b) => b.excitement - a.excitement)
				.map(({ gid }) => gid);
		}
		return order;
	};
};

// THE CUTS: the picture is on the most exciting game, by the numbers shown.
// They go up and down with every basket, so another has to be clearly ahead
// to take its place, or a little ahead and stay so; and a game stays on for a
// while first. A finish somewhere else far ahead of what's on is gone to
// almost at once.
const STAY_MS = 20_000;
const STAY_LEAST_MS = 8000;
const FAR_AHEAD = 30;
// (At a break: the horn, and on - and back again soon after it.)
const STAY_BREAK_MS = 5000;
const CLEARLY_AHEAD = 6;
const AHEAD_MS = 30_000;
// Over: its last play, and the final, before going on.
const FINAL_MS = 8000;
// One that wouldn't load (its plays aren't in the room yet) is let be.
const FAILED_MS = 10_000;
// A picture that takes a while to come up (`takes`: a phone's, built first)
// costs that much of every cut, so it's on for this many times as long before
// the next - and a break has to go on that long to be worth leaving for.
const WORTH_TAKES = 4;

export const createLiveDirector = () => {
	let on: { gid: number; since: number } | undefined;
	let endedAt: number | undefined;
	// Since when there has been a better one than what's on.
	let behindSince: number | undefined;
	// The one on is at a break; the one before it was left at one.
	let atBreak = false;
	let breakFrom = 0;
	let leftAtBreak: number | undefined;
	const failedAt = new Map<number, number>();
	return {
		// On this one from now.
		cut: (gid: number, now: number) => {
			if (on?.gid === gid) {
				return;
			}
			leftAtBreak = atBreak ? on?.gid : undefined;
			atBreak = false;
			on = { gid, since: now };
			endedAt = undefined;
			behindSince = undefined;
		},
		failed: (gid: number, now: number) => {
			failedAt.set(gid, now);
			if (on?.gid === gid) {
				on = undefined;
			}
		},
		// The one to go to now, of those live (`heat`: heatOf). Undefined: stay.
		// (`stay`: the one on was picked, and is watched to its end. `playing`: a
		// picture of it is up, so its final stays a moment. `takes`: how long the
		// next one's picture takes to come up.)
		next: (
			games: readonly { gid: number; heat: number; onBreak?: boolean }[],
			now: number,
			{ playing = true, stay = false, takes = 0 } = {},
		): number | undefined => {
			const here = games.find((game) => game.gid === on?.gid);
			const best = games
				.filter(
					({ gid }) =>
						gid !== on?.gid &&
						now - (failedAt.get(gid) ?? -Infinity) >= FAILED_MS,
				)
				.sort((a, b) => b.heat - a.heat || a.gid - b.gid)[0];
			if (!on) {
				return best?.gid;
			}
			if (!here) {
				endedAt ??= now;
				return !playing || now - endedAt >= FINAL_MS ? best?.gid : undefined;
			}
			endedAt = undefined;
			if (here.onBreak && !atBreak) {
				breakFrom = now;
			}
			atBreak = !!here.onBreak;
			const ahead = best ? best.heat - here.heat : 0;
			if (ahead > 0) {
				behindSince ??= now;
			} else {
				behindSince = undefined;
			}
			if (!best || behindSince === undefined || stay) {
				return undefined;
			}
			const worth = WORTH_TAKES * takes;
			if (here.onBreak && now - breakFrom < worth) {
				return undefined;
			}
			const least = here.onBreak
				? STAY_BREAK_MS
				: ahead >= FAR_AHEAD || best.gid === leftAtBreak
					? STAY_LEAST_MS
					: Math.max(STAY_MS, worth);
			// (On from when it came up, not from when it was gone to.)
			return now - on.since >= least + takes &&
				(here.onBreak ||
					ahead >= CLEARLY_AHEAD ||
					now - behindSince >= AHEAD_MS)
				? best.gid
				: undefined;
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
