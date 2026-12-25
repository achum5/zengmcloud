import { clockGame, clockGameLive } from "../../../../common/clockGame.ts";
import { roomNow } from "../../../../common/roomClock.ts";
import { local } from "../../../util/local.ts";
import { toWorker } from "../../../util/toWorker.ts";
import { buildsBesideHere } from "./buildFirst.ts";
import { haveOf, makeClockJoin, type ClockJoin } from "./clockJoin.ts";
import type { CourtInput } from "./director.ts";
import { CLOCK_AHEAD_MS } from "./joinTime.ts";
import { memoryShort } from "./memory.ts";
import { buildingAhead, courtInputOf } from "./prestage.ts";
import { logLine } from "./runLog.ts";
import { gamesAtOnce } from "./severalGames.ts";
import { nothingOfItUp, quietPicture, stageSoon } from "./stageCourt.ts";

// THE NEXT GAMES READY BEFORE THE PICTURE GOES TO THEM, on a phone. Going from
// game to game by itself (AllLive.tsx's Auto switch), the picture is on each
// for some twenty seconds - and each was built only once it was gone to: the
// 2D court for most of those twenty (Alex's iPhone, 2026-12-23). So while one
// plays, the games likeliest to be next have in hand what a picture of them
// comes up on, from where the league's clock is: the part it is in and those
// after it, and more as the clock gets on (stageCourt.ts stageSoon). Their
// pictures are up a moment after the cut then, nothing left to build.
//
// No more built beside the picture for it, but less: the game that is on is
// built only so far ahead too (Court3D's REACH_MOST_MS), not to its end - most
// of which nobody would see. All of them by the one builder there is room for,
// a good many parts at a time and then none for a while - the likeliest game
// first, the next of them once that one is ready.
// (What a page wants before its picture comes up, and some time to spare: a few
// parts being built in it.)
const LEAST_MS = CLOCK_AHEAD_MS + 5000;
const MOST_MS = LEAST_MS + 15_000;
// (Nothing of it in hand: from the part the clock is in by the time some is, and
// no more at first than will do.)
const FIRST_MS = LEAST_MS + 5000;
const BUILD_MS = 8000;
const TICK_MS = 250;
// (The likeliest, their plays read and gone through before there is a picture
// for it to hold up, or a builder free: a second or two of the few there are,
// where it goes on again soon - Alex's iPhone, 2026-12-24: 7 s after the first
// picture came up, 3 of them gone before any of the next game was begun.)
const READ_AHEAD = 2;
// (Its plays not here yet, or it would not build: asked again after this.)
const AGAIN_MS = 10_000;

type Next = {
	gid: number;
	input?: CourtInput;
	join?: ClockJoin;
	live: () => boolean;
	// Built through this part.
	through: number;
	notTill: number;
	stop?: AbortController;
	reading?: Promise<boolean>;
	// Its building fetched, once the first of it is built.
	building?: () => void;
};
let games = new Map<number, Next>();
// The one being built now: one at a time, and gone on with to the end of its
// piece even if others have got likelier meanwhile - who is best changes by the
// second, and pieces of three games begun are none to come up on.
let building: Next | undefined;
let timer: ReturnType<typeof setInterval> | undefined;

const readNow = async (next: Next) => {
	const feed: any = await toWorker("main", "getCourtFeed", next.gid);
	const clock =
		feed && feed !== "later" && feed.events && feed.initialBoxScore
			? clockGame(feed.initialBoxScore)
			: undefined;
	if (!clock) {
		return false;
	}
	const join = makeClockJoin(clock, feed.events);
	next.input = courtInputOf(
		feed.events,
		feed.initialBoxScore,
		local.getState().gender,
	);
	next.join = join;
	next.live = () => clockGameLive(clock, roomNow());
	next.building = () => buildingAhead(feed.initialBoxScore);
	return true;
};

const read = (next: Next) =>
	(next.reading ??= readNow(next).finally(() => {
		next.reading = undefined;
	}));
const readAhead = () => {
	const some = [...games.values()].slice(0, READ_AHEAD);
	if (some.some((next) => next.reading)) {
		return;
	}
	const next = some.find(
		(one) => !one.input && performance.now() >= one.notTill,
	);
	if (next) {
		read(next).then(
			(ok) => {
				if (!ok) {
					next.notTill = performance.now() + AGAIN_MS;
				}
			},
			(error: unknown) => {
				next.notTill = performance.now() + AGAIN_MS;
				console.error("3D: a game likely to be next", error);
			},
		);
	}
};

// Anything of it to build now?
const wanting = ({ join, live, through }: Next, now: number) =>
	!join || (live() && join.on(now + LEAST_MS) > through);

const work = async (next: Next) => {
	building = next;
	const stop = new AbortController();
	next.stop = stop;
	let ok = false;
	try {
		if (!next.input && !(await read(next))) {
			return;
		}
		const input = next.input!;
		const join = next.join!;
		// (Nothing of it in hand - or no more.)
		const behind = next.through < join.on(roomNow());
		const far = behind ? FIRST_MS : MOST_MS;
		const through = () => join.on(roomNow() + far);
		const from = performance.now();
		ok = await stageSoon(
			input,
			(sofar) => ({
				at: join(roomNow(), haveOf(sofar), behind ? BUILD_MS : 0),
				through: through(),
			}),
			(k) => join.hand(k, roomNow()),
			stop.signal,
		);
		if (ok) {
			next.building?.();
			next.building = undefined;
			next.through = through();
			logLine(
				`game ${next.gid}, maybe next: here through part ${next.through + 1} after ${((performance.now() - from) / 1000).toFixed(1)} s`,
			);
		}
	} catch (error) {
		console.error("3D: a game likely to be next", error);
	} finally {
		building = undefined;
		next.stop = undefined;
		// (Put aside for another game's page: from where it had got to, once
		// there is time for it again.)
		if (!ok && quietPicture()) {
			next.notTill = performance.now() + AGAIN_MS;
		}
	}
};

const tick = () => {
	if (memoryShort()) {
		building?.stop?.abort();
		return;
	}
	if (!buildsBesideHere() || gamesAtOnce() > 1) {
		return;
	}
	if (!quietPicture()) {
		if (nothingOfItUp()) {
			readAhead();
		}
		return;
	}
	if (building) {
		return;
	}
	for (const next of games.values()) {
		if (performance.now() >= next.notTill && wanting(next, roomNow())) {
			void work(next);
			return;
		}
	}
};

// The games it may be on next, the likeliest first. None: it stays where it is
// (`on`: which, its page up or about to be - one being built is that page's to
// go on with, not let go of a moment before it asks).
export const setNextUp = (gids: readonly number[], on?: number) => {
	const was = games;
	games = new Map(
		gids.map((gid) => [
			gid,
			was.get(gid) ??
				(building?.gid === gid ? building : undefined) ?? {
					gid,
					live: () => true,
					through: -1,
					notTill: 0,
				},
		]),
	);
	if (games.size === 0) {
		if (building?.gid !== on) {
			building?.stop?.abort();
		}
		clearInterval(timer);
		timer = undefined;
	} else {
		timer ??= setInterval(tick, TICK_MS);
	}
};
