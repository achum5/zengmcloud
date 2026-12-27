import type {
	CollegeScheduleGame,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { isSchoolTid, sidOfTid } from "../../../common/college.ts";
import { g } from "../../util/index.ts";
import { promiseWorker } from "../../util/promiseWorker.ts";
import { tabOpen } from "../../util/toUI.ts";
import {
	loadSchools,
	schoolSeasonsOf,
	toPlay,
	withCollegeRules,
} from "./sim.ts";
import type {
	CollegeSimJob,
	CollegeSimMessage,
	PlayedCollegeGame,
} from "./simGame.ts";
import { noteAhead } from "./speedLog.ts";
import {
	collegeReplayPlays,
	collegeReplayRules,
	collegeStoryRules,
} from "./replays.ts";
import { collegeReelPicks } from "./recapReels.ts";
import { scoutedGame, scoutWants } from "./scouting.ts";

// THE COLLEGE GAMES' SECOND WORKER (src/collegeSim): after each pro day's
// college games are saved, the next college day's games are sent off to be
// played there while this worker plays the next pro day; that day's college
// games are then only saved here (sim.ts). The page that started the sim
// starts the second worker (a shared worker can't start one itself) and
// hands it a channel to this one.
//
// A game played ahead is used only if neither school has played since it
// was sent (their records' games played, which a shared league's other
// devices bump too), so a team never plays with yesterday's injuries.
// Anything else - no page to start it, a page closed, a reply too slow -
// and the game is played here as before. A second worker that fails is
// done with for that page: one that couldn't play its games says so and
// they're played here at once, and one that never came up (it says when
// it is) is waited on only the once.

// How long a sim waits for games that were sent off before playing them
// here instead.
const WAIT_MS = 10_000;
// The second worker is put down when there has been nothing for it this
// long.
const IDLE_MS = 2 * 60_000;

type Ahead = {
	// Each school's games played when it was sent.
	gp: [number, number];
	sids: [number, number];
	reply: Promise<Map<number, PlayedCollegeGame> | undefined>;
};

const ahead = new Map<number, Ahead>();
let aheadLid: number | undefined;

let port: MessagePort | undefined;
let portHost: number | undefined;
// Has it said it's up?
let portUp = false;
// Pages that couldn't start one (an older page, or no Worker there).
const refused = new Set<number>();
let lastAttrs: string | undefined;
let nextId = 1;
const waiting = new Map<
	number,
	(reply: Map<number, PlayedCollegeGame> | undefined) => void
>();
let idleTimer: ReturnType<typeof setTimeout> | undefined;

const dropPort = () => {
	if (port) {
		try {
			port.postMessage({ close: true });
			port.close();
		} catch {}
	}
	port = undefined;
	portHost = undefined;
	portUp = false;
	lastAttrs = undefined;
	for (const resolve of waiting.values()) {
		resolve(undefined);
	}
	waiting.clear();
	if (idleTimer !== undefined) {
		clearTimeout(idleTimer);
		idleTimer = undefined;
	}
};

const stillIdle = () => {
	if (idleTimer !== undefined) {
		clearTimeout(idleTimer);
	}
	idleTimer = setTimeout(() => {
		idleTimer = undefined;
		if (waiting.size === 0) {
			dropPort();
		}
	}, IDLE_MS);
};

// How the page starts the second worker; a test can start one its own way.
type Starter = (port: MessagePort, hostID: number) => Promise<unknown>;
const startOnPage: Starter = (port, hostID) =>
	promiseWorker.postMessage(["startCollegeSim", port], hostID, [port]);
let starter = startOnPage;
export const setCollegeSimStarter = (start: Starter | undefined) => {
	dropPort();
	refused.clear();
	starter = start ?? startOnPage;
};

const getPort = async (hostID: number) => {
	if (port && portHost === hostID && tabOpen(hostID)) {
		return port;
	}
	dropPort();
	if (refused.has(hostID) || !tabOpen(hostID)) {
		return;
	}
	const channel = new MessageChannel();
	try {
		await Promise.race([
			starter(channel.port2, hostID),
			new Promise((_resolve, reject) => {
				setTimeout(() => reject(new Error("timed out")), WAIT_MS);
			}),
		]);
	} catch {
		refused.add(hostID);
		channel.port1.close();
		return;
	}
	port = channel.port1;
	portHost = hostID;
	port.onmessage = (event) => {
		const message = event.data as CollegeSimMessage;
		if ("up" in message) {
			portUp = true;
			return;
		}
		if (message.error !== undefined) {
			console.error(
				"The college games' second worker couldn't play its games, so they're played here.",
				message.error,
			);
			refused.add(hostID);
			// (Every game waiting on it is played here.)
			dropPort();
			return;
		}
		const resolve = waiting.get(message.id);
		if (resolve) {
			waiting.delete(message.id);
			resolve(new Map(message.played.map((played) => [played.gid, played])));
		}
		stillIdle();
	};
	return port;
};

const forgetOtherLeague = () => {
	if (aheadLid !== g.get("lid")) {
		ahead.clear();
		aheadLid = g.get("lid");
	}
};

// A new college season (or the schedule made again): nothing sent before
// it counts.
export const forgetAhead = () => {
	ahead.clear();
};

// A school's coach changed its lineup, playing time or rotation: its games
// sent before that are played again here, his way.
export const forgetSchoolAhead = (sid: number) => {
	for (const [gid, sent] of ahead) {
		if (sent.sids.includes(sid)) {
			ahead.delete(gid);
		}
	}
};

// The same for any team's lineup change, from BBGM's own roster and rotation
// steps (api): nothing to do for a pro team.
export const lineupChanged = (tid: number) => {
	if (isSchoolTid(tid)) {
		forgetSchoolAhead(sidOfTid(tid));
	}
};

// College History's own bookkeeping (history.ts): never a game's business,
// and big.
const NOT_FOR_GAMES = new Set(["collegeHistory", "collegeHistoryCareers"]);

// g as the sim reads it with the college rules in, but only what can be
// copied (no functions).
const collegeAttrs = () =>
	withCollegeRules(() => {
		const attrs: Record<string, unknown> = {};
		for (const [key, value] of Object.entries(g)) {
			if (typeof value !== "function" && !NOT_FOR_GAMES.has(key)) {
				attrs[key] = value;
			}
		}
		return attrs;
	});

const gpOf = (ss: SchoolSeason | undefined) => (ss ? ss.won + ss.lost : -1);

// Sends these games off to be played (each school once: a school's later
// game waits for its earlier one to be saved).
export const sendAhead = async (
	games: CollegeScheduleGame[],
	hostID: number | undefined,
) => {
	if (
		hostID === undefined ||
		typeof MessageChannel === "undefined" ||
		(navigator.hardwareConcurrency ?? 2) < 2
	) {
		return;
	}
	forgetOtherLeague();
	const seen = new Set<number>();
	const toSend: CollegeScheduleGame[] = [];
	for (const game of [...games].sort((a, b) => a.day - b.day)) {
		if (seen.has(sidOfTid(game.homeTid)) || seen.has(sidOfTid(game.awayTid))) {
			continue;
		}
		seen.add(sidOfTid(game.homeTid));
		seen.add(sidOfTid(game.awayTid));
		if (!ahead.has(game.gid)) {
			toSend.push(game);
		}
	}
	if (toSend.length === 0) {
		return;
	}
	const to = await getPort(hostID);
	if (!to) {
		return;
	}

	const sids = new Set<number>();
	for (const game of toSend) {
		sids.add(sidOfTid(game.homeTid));
		sids.add(sidOfTid(game.awayTid));
	}
	const schoolSeasons = await schoolSeasonsOf(sids);
	const loaded = await loadSchools(toSend);
	// (The nights' recap video's with every play kept - recapReels.ts - and
	// Auto-Save Replays' and Stories' - replays.ts.)
	const reels = collegeReelPicks(games);
	const replayRules = await collegeReplayRules(toSend[0]!.day);
	const storyRules = await collegeStoryRules(toSend[0]!.day);
	// (And the draft prospects', for their scouting reports - scouting.ts.)
	const wants = await scoutWants(toSend[0]!.day);
	const job: CollegeSimJob = {
		id: nextId++,
		injuryRate: g.get("injuryRate"),
		games: toSend.map((game) =>
			toPlay(
				game,
				loaded,
				reels.has(game.gid) ||
					collegeReplayPlays(replayRules, game) ||
					collegeReplayPlays(storyRules, game) ||
					scoutedGame(wants, game),
			),
		),
	};
	const attrs = collegeAttrs();
	const attrsText = JSON.stringify(attrs);
	if (attrsText !== lastAttrs) {
		job.attrs = attrs;
		lastAttrs = attrsText;
	}

	const reply = new Promise<Map<number, PlayedCollegeGame> | undefined>(
		(resolve) => {
			waiting.set(job.id, resolve);
		},
	);
	try {
		to.postMessage(job);
	} catch {
		refused.add(hostID);
		dropPort();
		return;
	}
	stillIdle();
	for (const game of toSend) {
		ahead.set(game.gid, {
			gp: [
				gpOf(schoolSeasons.get(sidOfTid(game.homeTid))),
				gpOf(schoolSeasons.get(sidOfTid(game.awayTid))),
			],
			sids: [sidOfTid(game.homeTid), sidOfTid(game.awayTid)],
			reply,
		});
	}
};

const waitFor = async (
	reply: Promise<Map<number, PlayedCollegeGame> | undefined>,
) => {
	let timer: ReturnType<typeof setTimeout> | undefined;
	const result = await Promise.race([
		reply,
		new Promise<"late">((resolve) => {
			timer = setTimeout(() => resolve("late"), WAIT_MS);
		}),
	]);
	clearTimeout(timer);
	if (result === "late") {
		// Gone (its page closed) or too slow: from now on, here. Never up at
		// all (it didn't load): not started again for that page.
		if (!portUp && portHost !== undefined) {
			refused.add(portHost);
		}
		dropPort();
		return;
	}
	return result;
};

// Whichever of these games were played ahead and still count, by gid.
export const playedAhead = async (
	games: CollegeScheduleGame[],
	schoolSeasons: Map<number, SchoolSeason>,
) => {
	const out = new Map<number, PlayedCollegeGame>();
	if (ahead.size === 0) {
		return out;
	}
	forgetOtherLeague();
	const t0 = performance.now();
	for (const game of games) {
		const sent = ahead.get(game.gid);
		if (!sent) {
			continue;
		}
		ahead.delete(game.gid);
		if (
			sent.gp[0] !== gpOf(schoolSeasons.get(sidOfTid(game.homeTid))) ||
			sent.gp[1] !== gpOf(schoolSeasons.get(sidOfTid(game.awayTid)))
		) {
			continue;
		}
		const played = (await waitFor(sent.reply))?.get(game.gid);
		if (played) {
			out.set(game.gid, played);
		}
	}
	noteAhead(out.size, performance.now() - t0);
	return out;
};
