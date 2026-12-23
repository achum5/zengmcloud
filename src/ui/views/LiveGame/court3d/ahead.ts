import { clockGame, clockGameLive } from "../../../../common/clockGame.ts";
import { roomNow } from "../../../../common/roomClock.ts";
import { local } from "../../../util/local.ts";
import { toWorker } from "../../../util/toWorker.ts";
import { builtAhead, courtsUp, onCourts } from "./aheadAsk.ts";
import { makeClockJoin } from "./clockJoin.ts";
import { courtInputOf } from "./prestage.ts";
import { logLine } from "./runLog.ts";
import { GAMES_KEPT } from "./savedParts.ts";
import { dropStagedCourt, leftToBuild, stageAhead } from "./stageCourt.ts";

// GAMES STAGED AHEAD OF BEING WATCHED. Staging a game and watching it, at
// once, came to more than a phone lets a page have: the worker staging the
// game's next piece beside the 3D picture, and Ben's iPhone 15 closed the
// page halfway through a first quarter (12-16). So the games this device is
// likely to watch next - its own team's, as soon as the night's results are
// here, and the game it is asked to watch (see aheadAsk.ts) - are staged
// while nothing else is on: no 3D picture up, the league not simming, the
// page in front. Each part is saved on the device as it comes (see
// savedParts.ts), the game let go of here and the worker put down after
// each; its page then reads the parts back and starts no worker at all. A
// game not staged ahead yet - or a game simmed and watched at once - is
// staged as ever while it is watched (see stageCourt.ts).
//
// (One on now on the league's clock: from where the clock is in it - its page
// comes in on it there, or later on: see clockJoin.ts.)
//
// A 3D picture of another game up part way through: that staging put down,
// to go on once nothing is up - from the parts saved by then. (One of the
// same game: its page's from then on, staged on for it.)

let wanted: number[] = [];
let going = false;
// (Each tried once a page load: one that will not stage is not tried again
// and again.)
const tried = new Set<number>();

const freeNow = () =>
	courtsUp().length === 0 &&
	!local.getState().gameSimInProgress &&
	local.getState().lid !== undefined &&
	(typeof document === "undefined" || document.visibilityState === "visible");
const CHECK_MS = 2000;
const whenFree = () =>
	new Promise<void>((resolve) => {
		const check = () => {
			if (freeNow()) {
				resolve();
			} else {
				setTimeout(check, CHECK_MS);
			}
		};
		check();
	});

// (Its plays not here yet: asked for again after this long, then twice as
// long each time.)
const LATER_MS = 5000;
const LATER_MOST_MS = 60_000;

const stageOne = async (
	gid: number,
): Promise<"done" | "put aside" | "later"> => {
	const feed: any = await toWorker("main", "getCourtFeed", gid);
	if (feed === "later") {
		return "later";
	}
	if (!feed?.events || !feed.initialBoxScore) {
		return "done";
	}
	// (Its plays took a while to come, and something else is on by now: a
	// game opened meanwhile. Alex's iPhone, 2026-12-23: the game after his
	// own built all through his own's picture.)
	if (!freeNow()) {
		return "put aside";
	}
	const input = courtInputOf(
		feed.events,
		feed.initialBoxScore,
		local.getState().gender,
	);
	const clock = clockGame(feed.initialBoxScore);
	const at =
		clock && clockGameLive(clock, roomNow())
			? makeClockJoin(clock, feed.events).on(roomNow())
			: 0;
	let aside = false;
	const stop = onCourts(() => {
		if (courtsUp().some((on) => on !== gid)) {
			aside = true;
			dropStagedCourt(gid);
		}
	});
	const from = performance.now();
	try {
		logLine(
			`staging game ${gid} ahead, nothing else on${at > 0 ? `, from part ${at + 1}: where the league's clock is` : ""}`,
		);
		const staged = await stageAhead(input, at, () => !aside);
		logLine(
			staged
				? `game ${gid} staged ahead in ${((performance.now() - from) / 1000).toFixed(1)} s, saved on this device`
				: `game ${gid} saved on this device already`,
		);
		builtAhead(gid);
		return "done";
	} catch (error) {
		if (aside) {
			logLine(`game ${gid} staging ahead put aside: a 3D picture came up`);
			return "put aside";
		}
		logLine(`game ${gid} not staged ahead: ${String(error).slice(0, 120)}`);
		return "done";
	} finally {
		stop();
	}
};

// Whether a game is all built and saved here, from where the league's clock is
// in it (or its start) - its page's to read back, nothing to build.
export const builtHere = async (
	events: any[],
	boxScore: any,
): Promise<boolean> => {
	const clock = clockGame(boxScore);
	const at =
		clock && clockGameLive(clock, roomNow())
			? makeClockJoin(clock, events).on(roomNow())
			: 0;
	const input = courtInputOf(events, boxScore, local.getState().gender);
	return (await leftToBuild(input, at)) === 0;
};

const goOn = async () => {
	going = true;
	let later = LATER_MS;
	try {
		while (wanted.length > 0) {
			await whenFree();
			const gid = wanted[0]!;
			const how = await stageOne(gid);
			if (how === "done") {
				tried.add(gid);
				wanted = wanted.filter((one) => one !== gid);
				later = LATER_MS;
			} else if (how === "later") {
				// (Behind the others, if it's still wanted by then.)
				const at = wanted.indexOf(gid);
				if (at >= 0) {
					wanted.push(...wanted.splice(at, 1));
				}
				await new Promise((resolve) => {
					setTimeout(resolve, later);
				});
				later = Math.min(2 * later, LATER_MOST_MS);
			}
		}
	} finally {
		going = false;
	}
};

// The games to stage ahead now, in place of any asked for before - the
// likeliest to be watched first (see the worker's courtGamesAhead), and no
// more of them than are kept saved: past that each one saved lets go of the
// one saved longest ago, the likeliest (see savedParts.ts GAMES_KEPT).
export const stageGamesAhead = (gids: number[]) => {
	wanted = gids.slice(0, GAMES_KEPT).filter((gid) => !tried.has(gid));
	if (!going && wanted.length > 0) {
		void goOn();
	}
};
