import {
	coarseRatingsAt,
	collegeLine,
	leagueCoarseRules,
} from "../../util/proCollege.ts";
import { PHASE, PHASE_TEXT, PLAYER } from "../../../common/constants.ts";
import { helpers } from "../../../common/helpers.ts";
import { g } from "../../util/index.ts";
import { clockGamesLiveTill } from "../../util/clockGames.ts";
import { getPhaseShown } from "../../util/liveGameGate.ts";
import { liveSpoilerGids } from "../../util/liveSpoilers.ts";
import { idb } from "../../db/index.ts";
import getOrder from "../draft/getOrder.ts";
import type { Game, GameAttributesLeague } from "../../../common/types.ts";
import type { Changeset } from "./changeset.ts";
import { type GameRow, postOfRows } from "./gameRows.ts";
import { championPosts, eventPosts } from "./leaguePosts.ts";
import { draftHeld, isServed } from "./draftNight.ts";
import { faBoardNews } from "./faBoardNews.ts";
import {
	injuryNotices,
	milestoneNotices,
	onTheClockNews,
	picksAwayNews,
	tradeNotices,
	waitingFor,
	weekNotices,
	type TradeEvent,
} from "./newsNotices.ts";
import { contractSummaryOfRecord } from "./normalizeRecords.ts";
import {
	atAnyLevel,
	coarsenRating,
	exemptFromCoarseRatings,
} from "../../../common/coarsenRating.ts";
import {
	recapNotificationParts,
	type RecapNotification,
} from "../../../common/recapNotification.ts";
import { getAutoRecapsForDay } from "../../util/getDayGamesForRecap.ts";
import { formatNumericDateRange } from "../../../common/calendarDates.ts";
import { isAllStarGame, isOffDay } from "../../../common/specialGames.ts";
import {
	isCollegeEvent,
	isCollegeGid,
	isSchoolTid,
	schoolTid,
} from "../../../common/college.ts";

// A notification as the league's Discord channel has it (discord.ts). Everybody
// reads that, so nobody is "you" in it.
export type ChannelPost = {
	title: string;
	// What a phone should show under the title, where that alone isn't the news
	// ("2/16/28 scores"). The body is for who opens Discord.
	text?: string;
	body?: string;
	// The team it's about, named over it where the title doesn't say.
	team?: number;
	// The team whose color it's in, where that's another or it isn't named.
	color?: number;
	// The title of several in a row, told as one ("Draft picks"), and how it
	// reads among them.
	several?: string;
	line?: string;
	// Whose news it is: it goes with everything of theirs too.
	teams?: number[];
	players?: PostPlayer[];
	// False: with theirs only, too small for everybody.
	feed?: false;
	// The teams whose GMs the league is waiting on: their news, and nobody
	// else's.
	asks?: number[];
	turn?: DraftTurn;
};

// How far a team was from a pick of its own when the news of that was made (0:
// on the clock). The next such news makes it old: the draft can go on while it
// waits to be sent.
export type DraftTurn = { tid: number; overall: number; away: number };

// `onlyIfThere`: not worth starting on him for.
export type PostPlayer = { pid: number; name: string; onlyIfThere?: boolean };

// A push notification to fan out to the OTHER devices in the league room. The
// acting device (the one whose app is open, that just made the change) writes
// this to Firestore; a Cloud Function delivers it to everyone else's phones.
export type SyncNotification = {
	title: string;
	body: string;
	// Which teams this is relevant to (their managing devices get pinged). null
	// means everyone in the room. Sim summaries are per-team (each GM gets their
	// own team's results); trades/roster moves/phase changes go to everyone.
	targetTids: number[] | null;
	// Where tapping the notification should go, as a league-RELATIVE path (no
	// leading "/l/{lid}"), e.g. "player/123" or "trade". The recipient's device
	// prepends its own lid, since lid differs per device. Omitted → the app root.
	path?: string;
	// The state this push is news of, when any device that sees it may send
	// it (the ready-up nudges, draftReady.ts): the notification is written
	// under this id, which the rules let be created once and never rewritten,
	// so the room sends one copy - the first device's.
	onceId?: string;
	// The games it's news of, or gives away: it waits for every one of them to
	// be over, wherever it's being played live (lateNotices.ts).
	gids?: number[];
	// Its post, a row to a game: those that are over needn't wait for the rest
	// (gameRows.ts).
	rows?: GameRow[];
	// Where that's by the league's clock: when, by the room's time
	// (roomClock.ts).
	notBefore?: number;
	// What the league's Discord channel gets for it. Without one, what goes to
	// everybody goes there as it is, and what's for some GMs only doesn't (nor
	// does anything with `false`): one item is one post, however many GMs are
	// told of it.
	post?: ChannelPost | false;
	turn?: DraftTurn;
};

// A league mate's school on the college level: the one their device coaches,
// or coaching none, follows (userSid ?? followSid, kept per device and
// written on its member doc beside its pro team). Their own school's games
// reach them by that pro team, as the team's own do.
export type MemberSchool = { tid: number; sid: number };

export type NotificationOpts = {
	isHost: boolean;
	authorName: string;
	// The room's members' schools. Read only when a sim played college games.
	memberSchools?: () => Promise<MemberSchool[]>;
	// What this device has told the room already (toldGame, toldBye), added to
	// here: a day's end tells of all of its games, and some were told as they
	// were played.
	told?: Set<string>;
	// The league's news goes to a Discord too, where all of the teams' does.
	discord?: boolean;
	// Sent by the league's own server, which is nobody's device. A phone gets
	// only what is about its own team from it: with 30 GMs, everybody's trades
	// and days off are too much for one.
	fromServer?: boolean;
};

// Whether a changeset is the end of a day (its countdown, game/play.ts).
export const endsDay = (changeset: Changeset) =>
	changeset.changes.some(
		(change) =>
			change.type === "put" &&
			change.store === "gameAttributes" &&
			change.id === "lastDailyCountdownDay",
	);

const toldGame = (gid: number) => `game:${gid}`;
const toldBye = (season: number, day: number | undefined, tid: number) =>
	`bye:${season}:${day}:${tid}`;

// The page a "your turn" notification for a given phase should open.
const phasePath = (phase: number): string => {
	switch (phase) {
		case PHASE.DRAFT_LOTTERY:
		case PHASE.DRAFT:
		case PHASE.AFTER_DRAFT:
			return "draft";
		case PHASE.RESIGN_PLAYERS:
			return "negotiation";
		case PHASE.EXPANSION_DRAFT:
			return "expansion_draft";
		case PHASE.FANTASY_DRAFT:
			return "fantasy_draft";
		default:
			return "standings";
	}
};

const phaseText = (phase: number): string =>
	(PHASE_TEXT as Record<string, string>)[String(phase)] ?? "a new phase";

const titleCase = (s: string): string =>
	s.replace(/\b\w/g, (c) => c.toUpperCase());

// Phases where games are actually played - the only ones where a team having no
// game in a sim is worth mentioning. In the offseason (free agency, preseason,
// the draft, re-signing) nobody plays, so "no game for your team" is just noise.
const GAME_PHASES = new Set<number>([
	PHASE.REGULAR_SEASON,
	PHASE.AFTER_TRADE_DEADLINE,
	PHASE.PLAYOFFS,
]);

// Minor transitions not worth announcing on their own.
const SKIP_PHASE_ANNOUNCE = new Set<number>([
	PHASE.AFTER_DRAFT,
	PHASE.AFTER_TRADE_DEADLINE,
]);

// ---- Live draft-lottery reveal gating -------------------------------------
//
// When the host runs the lottery in a synced league, the result is written to
// the DB (and would normally push "X won the #1 pick!") the instant the lottery
// runs - but the reveal is still animating pick-by-pick on every device. Pushing
// the winner now spoils it on everyone's phone. So while a reveal is active we
// HOLD the lottery notification and release it once the reveal finishes.
let lotteryRevealActiveUntil = 0;
let heldLotteryNotifications: SyncNotification[] = [];

// Safety cap: keep holding for at most this long without an explicit "reveal
// done" signal, so a host that crashes / navigates away mid-reveal can't
// permanently suppress the next lottery push.
const LOTTERY_HOLD_MAX_MS = 3 * 60 * 1000;

// Called on the host right when it runs the lottery, before that result's
// changeset is turned into notifications.
export const beginLotteryReveal = () => {
	lotteryRevealActiveUntil = Date.now() + LOTTERY_HOLD_MAX_MS;
	heldLotteryNotifications = [];
};

export const isLotteryRevealActive = (): boolean =>
	Date.now() < lotteryRevealActiveUntil;

const holdLotteryNotifications = (notifs: SyncNotification[]) => {
	heldLotteryNotifications.push(...notifs);
};

// Called when the reveal finishes: stop holding and hand back whatever we held
// so the caller can finally push it. Returns the held notifications regardless
// of the (possibly already-expired) active flag, so nothing is ever dropped.
export const endLotteryReveal = (): SyncNotification[] => {
	lotteryRevealActiveUntil = 0;
	const held = heldLotteryNotifications;
	heldLotteryNotifications = [];
	return held;
};

// Every rating that goes out in a notification passes through here.
//
// These are read straight off the stored player, so nothing here has been near
// the display coarsening every screen applies - a league hiding the ones digit
// was still getting "(58/78)" pushed to its phones, and one hiding ratings
// outright was getting them too. Same rule as everywhere else: gone entirely
// under No Visible Player Ratings, floored to the tens digit under Coarse
// Ratings, and left exact for a draft class when the prospects exemption is on,
// since those numbers ARE the scouting report, and for a user team's players
// when the league shows those in full.
//
// Display only. Anything that RANKS or thresholds on a rating (the free-agent
// ordering below, the re-sign potential bar) keeps using the true values - a
// top-5 chosen from 0-10 inputs would be a coin flip.
const displayRating = (
	value: unknown,
	{ exact = false }: { exact?: boolean } = {},
): number | undefined => {
	if (typeof value !== "number") {
		return undefined;
	}
	if (g.get("challengeNoRatings")) {
		return undefined;
	}
	// (These are all pro players: free agents, re-signings, the draft.)
	if (!coarseRatingsAt("pro")) {
		return value;
	}
	if (exact) {
		return value;
	}
	return coarsenRating(value);
};

// "58/78", or "58 ovr" when there's no potential, or "" when ratings are hidden.
const ratingPair = (
	ovr: unknown,
	pot: unknown,
	opts?: { exact?: boolean },
): string => {
	const o = displayRating(ovr, opts);
	const p = displayRating(pot, opts);
	if (o !== undefined && p !== undefined) {
		return `${o}/${p}`;
	}
	if (o !== undefined) {
		return `${o} ovr`;
	}
	return "";
};

// Is this player spared the coarsening - an undrafted prospect, or on a user
// team where the league shows those in full? (A notification goes to the whole
// league: the league's rule, never this device's own-team exemption.)
const exactForAll = (p: any): boolean =>
	exemptFromCoarseRatings(p?.tid, atAnyLevel(leagueCoarseRules()));

// The current best available free agents, as "Name (ovr/pot)" lines.
const topFreeAgentsText = async (): Promise<string> => {
	let fas: any[] = [];
	try {
		fas = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.FREE_AGENT,
		);
	} catch {
		fas = [];
	}
	const ranked = fas
		.map((p) => {
			const rating = currentRating(p);
			return { name: playerName(p), ovr: rating?.ovr, pot: rating?.pot };
		})
		.filter((x) => typeof x.ovr === "number")
		.sort((a, b) => b.ovr! - a.ovr! || (b.pot ?? 0) - (a.pot ?? 0))
		.slice(0, 5);
	if (ranked.length === 0) {
		return "Free agency is open.";
	}
	return ranked
		.map((r) => {
			const rating = ratingPair(r.ovr, r.pot);
			return rating ? `${r.name} (${rating})` : r.name;
		})
		.join("\n");
};

// A single broadcast notification announcing a phase transition. Free agency
// lists the top available free agents; other phases get a fitting one-liner.
// Returns [] for minor transitions we don't announce.
const buildPhaseChangeNotifications = async (
	phase: number,
): Promise<SyncNotification[]> => {
	if (SKIP_PHASE_ANNOUNCE.has(phase)) {
		return [];
	}
	const season = g.get("season");
	const name = titleCase(phaseText(phase));

	let title = `Advanced to ${season} ${name}!`;
	let body = "";
	const path = phasePath(phase);

	switch (phase) {
		case PHASE.FREE_AGENCY:
			title = `Advanced to ${season} Free Agency!`;
			body = await topFreeAgentsText();
			break;
		case PHASE.DRAFT_LOTTERY:
			// No body: advancing INTO the lottery hasn't decided anything yet, so
			// don't imply the picks have landed. Just the "Advanced to ... Draft
			// Lottery!" title.
			break;
		case PHASE.DRAFT:
			body = "The draft is here — make your picks.";
			break;
		case PHASE.RESIGN_PLAYERS:
			body = "Re-sign your players before free agency opens.";
			break;
		case PHASE.PLAYOFFS:
			title = `The ${season} Playoffs are here!`;
			body = "The bracket is set.";
			break;
		case PHASE.PRESEASON:
			body = `The ${season} preseason has begun.`;
			break;
		case PHASE.REGULAR_SEASON:
			title = `The ${season} season is underway!`;
			body = "";
			break;
		default:
			body = "The league advanced.";
	}

	// (Every device shows the phase before for as long as a game of it is
	// live: see liveGameGate.ts.)
	const early = (await getPhaseShown()) !== phase;
	const notBefore = early ? clockGamesLiveTill() : undefined;
	return [
		{
			title,
			body,
			targetTids: null,
			path,
			...(early ? { gids: [...liveSpoilerGids()] } : {}),
			...(notBefore === undefined ? {} : { notBefore }),
		},
	];
};

// How the sim was triggered maps to a human description of the span.
const simPeriod = (label: string): string => {
	if (label === "playMenu.day") {
		return "today";
	}
	if (label === "playMenu.week") {
		return "this week";
	}
	if (label === "playMenu.month") {
		return "this month";
	}
	return "recently";
};

// If this changeset advanced the game phase, return the new phase number.
const newPhaseFromChangeset = (changeset: Changeset): number | undefined => {
	for (const change of changeset.changes) {
		if (
			change.store === "gameAttributes" &&
			change.id === "phase" &&
			change.type === "put"
		) {
			const value = (change.value as { value?: unknown })?.value;
			if (typeof value === "number") {
				return value;
			}
		}
	}
	return undefined;
};

// The completed REGULAR games this sim added, for the current season. The
// All-Star game (special tids -1/-2) is left out - it belongs to no user team
// and is announced on its own (see simAllStars / allStarBody).
const simGames = (changeset: Changeset, season: number): Game[] => {
	const games: Game[] = [];
	for (const change of changeset.changes) {
		if (change.store === "games" && change.type === "put") {
			const game = change.value as Game;
			if (
				game &&
				game.won &&
				game.lost &&
				game.season === season &&
				game.won.tid >= 0 &&
				game.lost.tid >= 0
			) {
				games.push(game);
			}
		}
	}
	return games;
};

// The All-Star record this sim finalized, if any: an allStars put for the
// current season whose game was actually played (a score is present). Carries
// everything the recap needs - team names + score, MVP, and the Slam Dunk /
// Three-Point contest results - so no cache lookup is required.
const simAllStars = (changeset: Changeset, season: number): any => {
	for (const change of changeset.changes) {
		if (
			change.store === "allStars" &&
			change.type === "put" &&
			(change.value as any)?.season === season &&
			Array.isArray((change.value as any)?.score)
		) {
			return change.value;
		}
	}
	return undefined;
};

// The All-Star Weekend recap body: game score (winner first), MVP, and the
// Slam Dunk / Three-Point contest winners - whichever of them took place.
const allStarBody = (allStars: any): string => {
	const names: [string, string] = allStars.teamNames ?? ["Team 1", "Team 2"];
	const [s0, s1]: [number, number] = allStars.score ?? [0, 0];
	const lines = [
		s0 >= s1
			? `${names[0]} ${s0}, ${names[1]} ${s1}`
			: `${names[1]} ${s1}, ${names[0]} ${s0}`,
	];
	if (allStars.mvp?.name) {
		lines.push(`MVP: ${allStars.mvp.name}`);
	}
	const winnerName = (contest: any): string | undefined =>
		typeof contest?.winner === "number"
			? contest.players?.[contest.winner]?.name
			: undefined;
	const dunkWinner = winnerName(allStars.dunk);
	if (dunkWinner) {
		lines.push(`Dunk contest: ${dunkWinner}`);
	}
	const threeWinner = winnerName(allStars.three);
	if (threeWinner) {
		lines.push(`3-point contest: ${threeWinner}`);
	}
	return lines.join("\n");
};

// The best performer on a team in a game, by Game Score. Skips players who
// didn't play. Returns undefined if there's no usable box score (e.g. a
// non-basketball league, where Game Score doesn't apply).
const topScorer = (players: any[] | undefined): any => {
	let best: any;
	let bestScore = -Infinity;
	for (const p of players ?? []) {
		if (!p || (typeof p.min === "number" && p.min <= 0)) {
			continue;
		}
		const score = helpers.gameScore(p);
		if (
			typeof score === "number" &&
			!Number.isNaN(score) &&
			score > bestScore
		) {
			bestScore = score;
			best = p;
		}
	}
	return best;
};

// The best N performers on a team in a game, by Game Score, best first. Skips
// players who didn't play / have no usable box score.
const topScorers = (players: any[] | undefined, n: number): any[] =>
	(players ?? [])
		.filter((p) => p && !(typeof p.min === "number" && p.min <= 0))
		.map((p) => ({ p, score: helpers.gameScore(p) }))
		.filter(({ score }) => typeof score === "number" && !Number.isNaN(score))
		.sort((a, b) => b.score - a.score)
		.slice(0, n)
		.map(({ p }) => p);

// ESPN-style short team name for a score headline ("Unicorns", "Massacre").
const headlineName = (
	team: { region?: string; name?: string; abbrev?: string } | undefined,
): string => team?.name || team?.region || team?.abbrev || "Team";

// "Jayson Tatum: 30 PTS, 8 REB, 11 AST", or undefined if we can't build one.
const statLine = (p: any): string | undefined => {
	if (!p || typeof p.pts !== "number") {
		return undefined;
	}
	const reb = (p.orb ?? 0) + (p.drb ?? 0);
	const ast = p.ast ?? 0;
	return `${p.name}: ${p.pts} PTS, ${reb} REB, ${ast} AST`;
};

// One game from a team's perspective, split into the result line and the two
// top-performer stat lines:
//   result:    "Boston Massacre W vs DET 110-86"
//   statLines: ["Jayson Tatum: 30 PTS, 8 REB, 11 AST",
//               "Cade Cunningham: 28 PTS, 7 REB, 4 AST"]
// includeTeamName puts the team name on the result line.
const gameParts = (
	game: Game,
	tid: number,
	teamName: string,
	teamById: Map<number, { abbrev?: string }>,
	includeTeamName: boolean,
	resultSuffix = "",
): { result: string; statLines: string[] } => {
	const won = game.won.tid === tid;
	const myPts = won ? game.won.pts : game.lost.pts;
	const oppPts = won ? game.lost.pts : game.won.pts;
	const oppTid = won ? game.lost.tid : game.won.tid;
	// teams[0] is the home team in ZenGM.
	const home = game.teams[0]?.tid === tid;
	const oppAbbrev = teamById.get(oppTid)?.abbrev ?? "OPP";

	const result = `${includeTeamName ? `${teamName} ` : ""}${won ? "W" : "L"} ${home ? "vs" : "@"} ${oppAbbrev} ${myPts}-${oppPts}${resultSuffix}`;

	const myTeam = game.teams.find((t: any) => t.tid === tid);
	const oppTeam = game.teams.find((t: any) => t.tid === oppTid);

	const statLines = [
		statLine(topScorer(myTeam?.players)),
		statLine(topScorer(oppTeam?.players)),
	].filter((line): line is string => line !== undefined);

	return { result, statLines };
};

// The multi-game body block: result line followed by its stat lines.
const gameBlock = (
	game: Game,
	tid: number,
	teamName: string,
	teamById: Map<number, { abbrev?: string }>,
): string => {
	const { result, statLines } = gameParts(game, tid, teamName, teamById, false);
	return [result, ...statLines].join("\n");
};

// Show full stat-line detail for at most this many games, so a week/month sim
// doesn't produce an enormous notification.
const MAX_DETAILED_GAMES = 3;

// Build one detailed notification per managed team, each targeted so a GM only
// gets their own team's results. Reads current cache state (post-sim truth) for
// team names and season records.
// The current playoff round's series scores as one notification body, e.g.
//   BOS 2-1 MIA
//   DEN 3-0 LAL
// Shown to a user whose team isn't playing, so they can follow the bracket.
// Undefined if there are no series to show.
const playoffSeriesScores = (
	playoffSeries: { currentRound: number; series: any[][] },
	teamById: Map<number, { abbrev?: string }>,
	games: readonly Game[],
): { text: string; rows?: GameRow[] } | undefined => {
	const round = playoffSeries.series[playoffSeries.currentRound];
	if (!round || round.length === 0) {
		return undefined;
	}

	const abbrevOf = (t: { tid: number; abbrev?: string }): string =>
		t.abbrev ?? teamById.get(t.tid)?.abbrev ?? "???";

	const rows: GameRow[] = [];
	let told = 0;
	for (const matchup of round) {
		const { home, away } = matchup;
		if (!away) {
			// A bye (odd bracket) - nothing to score.
			continue;
		}
		// Leader first for quick scanning; tie keeps home first.
		const [a, b] = home.won >= away.won ? [home, away] : [away, home];
		const tids = [a.tid, b.tid];
		const its = games.filter(
			({ won, lost }) => tids.includes(won.tid) && tids.includes(lost.tid),
		);
		told += its.length;
		rows.push({
			gids: its.map(({ gid }) => gid),
			text: `${abbrevOf(a)} ${a.won}-${b.won} ${abbrevOf(b)}`,
		});
	}
	if (rows.length === 0) {
		return undefined;
	}
	return {
		text: postOfRows("", rows).text,
		// (Past the round these were in, who is in the next one is news of any.)
		...(told === games.length ? { rows } : {}),
	};
};

// The completed games from this sim as a simple scoreboard, winner first, e.g.
//   ATL 120-114 CHA
//   MIA 105-98 CHI
// Shown during the play-in tournament (single-elimination, not series) to a
// user whose team isn't playing that day. Undefined if there are no games.
const dayGameScores = (
	games: Game[],
	teamById: Map<number, { abbrev?: string }>,
): string | undefined => {
	const abbrevOf = (tid: number): string => teamById.get(tid)?.abbrev ?? "???";
	const lines = games
		.slice()
		.sort((a, b) => a.gid - b.gid)
		.map(
			(game) =>
				`${abbrevOf(game.won.tid)} ${game.won.pts}-${game.lost.pts} ${abbrevOf(game.lost.tid)}`,
		);
	return lines.length > 0 ? lines.join("\n") : undefined;
};

// The joint in a final-score headline, read from the WINNER's side:
//
//   Celtics (34-27) 106 vs. Hawks (14-48) 100   - won at home
//   Celtics (34-27) 106 @ Hawks (14-48) 100     - won on the road
//
// It used to be a comma, which said nothing. Where a game was played is half of
// what makes the result interesting - a road win over a good team and a home
// win over a bad one read completely differently - and the headline already has
// both teams in winner-first order, so the venue costs no extra space.
//
// teams[0] is the home team in ZenGM. A neutral site (the Finals under that
// setting, and any exhibition) is neither team's building, so it reads "vs."
// rather than crediting somebody with a road win nobody travelled for. Same for
// a game whose teams array is missing: "vs." claims less.
export const scoreSeparator = (game: {
	teams?: readonly { tid: number }[];
	won: { tid: number };
	neutralSite?: boolean;
}): string => {
	if (game.neutralSite) {
		return "vs.";
	}
	const homeTid = game.teams?.[0]?.tid;
	return homeTid !== undefined && homeTid !== game.won.tid ? "@" : "vs.";
};

// On a bye day, show at most this many of the league's games so the
// notification stays compact.
const MAX_BYE_DAY_GAMES = 5;

// The span's most notable games, ranked by the best individual performance
// (Game Score) in each, winner first: "ATL 120-114 CHA". Shown to a user whose
// team had a bye, so they can see the day's headline results around the league.
// Undefined if there are no games to show.
const biggestGamesText = (
	games: Game[],
	teamById: Map<number, { abbrev?: string }>,
	n: number,
): string | undefined => {
	const abbrevOf = (tid: number): string => teamById.get(tid)?.abbrev ?? "???";
	const bestGameScore = (game: Game): number => {
		let best = -Infinity;
		for (const t of game.teams as any[]) {
			const p = topScorer(t?.players);
			const score = p ? helpers.gameScore(p) : undefined;
			if (typeof score === "number" && !Number.isNaN(score) && score > best) {
				best = score;
			}
		}
		return best;
	};
	const lines = games
		.map((game) => ({ game, score: bestGameScore(game) }))
		.sort((a, b) => b.score - a.score || a.game.gid - b.game.gid)
		.slice(0, n)
		.map(
			({ game }) =>
				`${abbrevOf(game.won.tid)} ${game.won.pts}-${game.lost.pts} ${abbrevOf(game.lost.tid)}`,
		);
	return lines.length > 0 ? lines.join("\n") : undefined;
};

// THE DAY A GAME NOTIFICATION IS ABOUT, leading its title, so each one in a
// stack says which night it was: "11/12/25 - Lakers 110 vs. Celtics 86"
// (Alex, 2026-11-24, in place of a line of its own under the title).
// "11/14–11/20/25" for a week on the NBA calendar; on classic numbered days
// "Day 34" or "Days 30–36". Undefined when the games carry neither.
export const gamesDateLabel = (
	games: readonly { date?: string; day?: number }[],
): string | undefined => {
	const dates = games
		.map((game) => game.date)
		.filter((date): date is string => date !== undefined)
		.sort();
	if (dates.length > 0) {
		return formatNumericDateRange(dates[0]!, dates.at(-1)!);
	}
	const days = games
		.map((game) => game.day)
		.filter((day): day is number => typeof day === "number")
		.sort((a, b) => a - b);
	if (days.length === 0) {
		return undefined;
	}
	return days[0] === days.at(-1)
		? `Day ${days[0]}`
		: `Days ${days[0]}–${days.at(-1)}`;
};

const withDate = (label: string | undefined, title: string) =>
	label === undefined ? title : `${label} - ${title}`;

// A school in a headline: its name ("Duke", not "Blue Devils" - a school
// goes by its name, as the scores do), after its Top 25 rank going in.
const schoolHeadlineName = (
	school: { region?: string; name?: string; abbrev?: string } | undefined,
	rank: number | undefined,
): string =>
	`${rank !== undefined ? `No. ${rank} ` : ""}${
		school?.region || school?.name || school?.abbrev || "School"
	}`;

// A league mate's school's games, as their pro team's are pushed to them:
// one game is a final-score headline ("No. 3 Duke (18-4) 82 @ North Carolina
// (15-7) 75") with the top two scorers of each side under it, tagged with
// their school's abbrev; more (a week) the school's record over them, then
// each game. Sent to the pro teams of the mates whose school it is.
const buildSchoolGameNotifications = async (
	collegeGames: Game[],
	memberSchools: MemberSchool[],
	period: string,
	season: number,
): Promise<SyncNotification[]> => {
	// Each school a mate has, and whose pro teams to ping for it.
	const tidsBySchool = new Map<number, number[]>();
	for (const { tid, sid } of memberSchools) {
		const school = schoolTid(sid);
		const tids = tidsBySchool.get(school) ?? [];
		if (!tids.includes(tid)) {
			tids.push(tid);
		}
		tidsBySchool.set(school, tids);
	}
	if (tidsBySchool.size === 0) {
		return [];
	}

	const schoolCache = new Map<number, any>();
	const schoolOf = async (tid: number) => {
		if (!schoolCache.has(tid)) {
			let school;
			try {
				school = await idb.cache.teams.get(tid);
			} catch {
				// A name is a nicety.
			}
			schoolCache.set(tid, school);
		}
		return schoolCache.get(tid);
	};
	const recordOf = async (
		tid: number,
		game: Game | undefined,
	): Promise<string> => {
		try {
			const teamSeason = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsBySeasonTid",
				[season, tid],
			);
			if (teamSeason) {
				return `${teamSeason.won}-${teamSeason.lost}`;
			}
		} catch {
			// Fall back to the record the game carries.
		}
		const team = game?.teams.find((t) => t.tid === tid);
		return typeof team?.won === "number" && typeof team?.lost === "number"
			? `${team.won}-${team.lost}`
			: "";
	};
	const rankIn = (game: Game, tid: number): number | undefined => {
		const rank = game.teams.find((t) => t.tid === tid)?.rank;
		return typeof rank === "number" ? rank : undefined;
	};

	const notifications: SyncNotification[] = [];
	for (const [tid, targetTids] of tidsBySchool) {
		const schoolGames = collegeGames
			.filter((game) => game.won.tid === tid || game.lost.tid === tid)
			.sort((a, b) => a.gid - b.gid);
		if (schoolGames.length === 0) {
			continue;
		}
		const school = await schoolOf(tid);
		const schoolPart = school?.abbrev ? `${school.abbrev}_${tid}` : undefined;
		const logPath = schoolPart
			? `game_log/${schoolPart}/${season}`
			: "standings";

		let title: string;
		let channelTitle: string;
		let channelBody: string;
		let path = logPath;
		let body: string;
		if (schoolGames.length === 1) {
			const game = schoolGames[0]!;
			const winner = await schoolOf(game.won.tid);
			const loser = await schoolOf(game.lost.tid);
			const winnerRec = await recordOf(game.won.tid, game);
			const loserRec = await recordOf(game.lost.tid, game);
			const separator = scoreSeparator(game);
			const side = (
				s: any,
				rank: number | undefined,
				rec: string,
				pts: number,
			) => `${schoolHeadlineName(s, rank)}${rec ? ` (${rec})` : ""} ${pts}`;
			title = `${side(winner, rankIn(game, game.won.tid), winnerRec, game.won.pts)} ${separator} ${side(loser, rankIn(game, game.lost.tid), loserRec, game.lost.pts)}`;
			// (Their records go under it there, as the pros' do.)
			channelTitle = `${side(winner, rankIn(game, game.won.tid), "", game.won.pts)} ${separator} ${side(loser, rankIn(game, game.lost.tid), "", game.lost.pts)}`;
			const records =
				winnerRec !== "" && loserRec !== ""
					? [
							`${schoolHeadlineName(winner, undefined)} ${winnerRec}, ${schoolHeadlineName(loser, undefined)} ${loserRec}`,
						]
					: [];
			if (schoolPart) {
				path = `${logPath}/${game.gid}`;
			}

			const playersOf = (teamTid: number) =>
				game.teams.find((t) => t.tid === teamTid)?.players;
			const labeled = (ab: string | undefined, p: any): string | undefined => {
				const line = statLine(p);
				return line ? (ab ? `${ab} ${line}` : line) : undefined;
			};
			const lines = [
				...topScorers(playersOf(game.won.tid), 2).map((p) =>
					labeled(winner?.abbrev, p),
				),
				...topScorers(playersOf(game.lost.tid), 2).map((p) =>
					labeled(loser?.abbrev, p),
				),
			].filter((l): l is string => l !== undefined);
			body =
				lines.length > 0
					? lines.join("\n")
					: `Final: ${schoolHeadlineName(winner, undefined)} ${game.won.pts} ${separator} ${schoolHeadlineName(loser, undefined)} ${game.lost.pts}.`;
			channelBody = [...records, ...lines].join("\n");
		} else {
			const wins = schoolGames.filter((game) => game.won.tid === tid).length;
			const losses = schoolGames.length - wins;
			const record = await recordOf(tid, schoolGames.at(-1));
			title = `${schoolHeadlineName(school, undefined)} went ${wins}-${losses} ${period}${record ? ` (now ${record})` : ""}`;
			const teamById = new Map<number, { abbrev?: string }>();
			for (const game of schoolGames) {
				for (const t of game.teams) {
					teamById.set(t.tid, (await schoolOf(t.tid)) ?? {});
				}
			}
			const blocks = schoolGames
				.slice(0, MAX_DETAILED_GAMES)
				.map((game) => gameBlock(game, tid, "", teamById));
			body = blocks.join("\n\n");
			if (schoolGames.length > MAX_DETAILED_GAMES) {
				body += `\n…and ${schoolGames.length - MAX_DETAILED_GAMES} more.`;
			}
			channelTitle = title;
			channelBody = body;
		}

		notifications.push(
			waitingFor(
				{
					title: withDate(gamesDateLabel(schoolGames), title),
					body,
					targetTids,
					path,
					post: {
						title: withDate(gamesDateLabel(schoolGames), channelTitle),
						body: channelBody,
						color: tid,
					},
				},
				schoolGames,
			),
		);
	}
	return notifications;
};

// A DAY'S NEWS IS TOLD AS THE DAY ENDS, all of its games', however each was
// played. Some went out before then telling nobody: one simmed or played on
// its own, a league mate's own, all of a day's under auto play's real clock as
// they tip. The day's end can be a changeset of its own, or come with only
// what was left of the day (game/dayClose.ts), so the rest of the day's games
// are put with it (`added`: which, as some of them may have been told - a game
// watched live is, once it's over).
const withDaysGames = async (
	changeset: Changeset,
	season: number,
): Promise<{ changeset: Changeset; added: ReadonlySet<number> }> => {
	const added = new Set<number>();
	let day: number | undefined;
	const gids = new Set<unknown>();
	for (const change of changeset.changes) {
		if (change.type !== "put") {
			continue;
		}
		if (change.store === "games") {
			gids.add(change.id);
		} else if (
			change.store === "gameAttributes" &&
			change.id === "lastDailyCountdownDay"
		) {
			day = (
				change.value as {
					value?: GameAttributesLeague["lastDailyCountdownDay"];
				}
			).value?.day;
		}
	}
	if (day === undefined) {
		return { changeset, added };
	}
	const changes: Changeset["changes"] = [];
	for (const game of await idb.cache.games.getAll()) {
		if (
			game.season === season &&
			game.day === day &&
			!isCollegeGid(game.gid) &&
			!gids.has(game.gid)
		) {
			added.add(game.gid);
			changes.push({ store: "games", id: game.gid, type: "put", value: game });
			if (isAllStarGame(game.teams[0].tid, game.teams[1].tid)) {
				const allStars = await idb.cache.allStars.get(season);
				if (allStars) {
					changes.push({
						store: "allStars",
						id: season,
						type: "put",
						value: allStars,
					});
				}
			}
		}
	}
	return {
		changeset: { ...changeset, changes: [...changeset.changes, ...changes] },
		added,
	};
};

// Which teams have a game on a day, played or still to play, and whether any
// of the day's are still to play: a bye is told once the day is over, to a
// team that had no game in it.
const daysTeams = async (season: number, day: number | undefined) => {
	const tids = new Set<number>();
	let over = true;
	if (day !== undefined) {
		for (const game of await idb.cache.games.getAll()) {
			if (
				game.season === season &&
				game.day === day &&
				!isCollegeGid(game.gid)
			) {
				for (const { tid } of game.teams) {
					tids.add(tid);
				}
			}
		}
		for (const game of await idb.cache.schedule.getAll()) {
			if (
				game.day === day &&
				!isCollegeGid(game.gid) &&
				!isOffDay(game.homeTid, game.awayTid)
			) {
				over = false;
			}
		}
	}
	return { tids, over };
};

// What else a team's games were news of (newsNotices.ts). The scores go out
// whatever becomes of it.
const teamNews = async (tid: number, teamGames: Game[]) => {
	try {
		return [
			...(await injuryNotices(tid, teamGames)),
			...(g.get("phase") === PHASE.PLAYOFFS
				? []
				: await milestoneNotices(tid, teamGames)),
		];
	} catch (error) {
		console.error("Team news notifications failed", error);
		return [];
	}
};

const weekNews = async (tids: number[], latest: Game) => {
	try {
		return await weekNotices(tids, latest);
	} catch (error) {
		console.error("Week notifications failed", error);
		return [];
	}
};

const buildSimNotifications = async (
	label: string,
	changeset: Changeset,
	// The games not in this changeset itself (withDaysGames).
	added: ReadonlySet<number>,
	{
		memberSchools,
		told,
		discord,
		fromServer,
	}: Omit<NotificationOpts, "isHost" | "authorName">,
): Promise<SyncNotification[]> => {
	const period = simPeriod(label);
	const phase = g.get("phase");
	const season = g.get("season");
	const userTids = g.get("userTids");
	const alreadyTold = (gid: number) =>
		added.has(gid) && told?.has(toldGame(gid)) === true;

	// A day sims the college level's nights with the pros' (one clock). The
	// pros' pushes are about the pros' games: a school in one read "???" (its
	// row isn't a pro team), and the college night's 300 games crowded the
	// pros' out of a bye day's "around the league". A league mate's school's
	// games come to them on their own.
	const allGames = simGames(changeset, season);
	const games = allGames.filter((game) => !isCollegeGid(game.gid));
	const collegeGames = allGames.filter((game) => isCollegeGid(game.gid));
	const teams = await idb.cache.teams.getAll();
	const teamById = new Map(teams.map((t) => [t.tid, t]));

	// "25-12" - a team's season record (post-sim), or "" if unavailable.
	const recordOf = async (recTid: number): Promise<string> => {
		try {
			const teamSeason = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsBySeasonTid",
				[season, recTid],
			);
			if (teamSeason) {
				return `${teamSeason.won}-${teamSeason.lost}`;
			}
		} catch {
			// The record is a nicety, not essential.
		}
		return "";
	};

	const notifications: SyncNotification[] = [];

	// A simmed free agency day has no games, so it was silent - announce every
	// day to the whole room: days remaining plus the day's biggest signings.
	if (phase === PHASE.FREE_AGENCY && games.length === 0) {
		const daysLeft = g.get("daysLeft");
		// (A school's signings are the college level's news, not free agency's.)
		const signingEvents = changesToValues(changeset, "events").filter(
			(e) =>
				e &&
				e.type === "freeAgent" &&
				e.contract &&
				Array.isArray(e.pids) &&
				Array.isArray(e.tids) &&
				!isCollegeEvent(e),
		);
		signingEvents.sort(
			(a, b) => (b.contract?.amount ?? 0) - (a.contract?.amount ?? 0),
		);

		const lines: string[] = [];
		for (const e of signingEvents) {
			if (lines.length >= 3) {
				break;
			}
			try {
				const p = await idb.cache.players.get(e.pids[0]);
				if (!p) {
					continue;
				}
				const abbrev = teamById.get(e.tids[0])?.abbrev ?? "???";
				lines.push(
					`${p.firstName} ${p.lastName} → ${abbrev} ${helpers.formatCurrencyBase(
						g.get("currencyFormat"),
						e.contract.amount / 1000,
						"M",
					)}`,
				);
			} catch {
				// Name lookup is a nicety; skip the line.
			}
		}
		const more = signingEvents.length - lines.length;

		const body = [
			`${daysLeft} ${daysLeft === 1 ? "day" : "days"} of free agency left.`,
			lines.length > 0 ? lines.join("\n") : "No signings today.",
			...(more > 0 ? [`+${more} more signings`] : []),
		].join("\n");

		notifications.push({
			title: "Free agency day simmed",
			body,
			targetTids: null,
			path: "free_agents",
			post: { title: "Free agency day simmed", text: body },
		});

		return notifications;
	}

	// All-Star Weekend just wrapped: announce the game score plus the Slam Dunk
	// / Three-Point winners to the WHOLE room. The All-Star game belongs to no
	// user team, so without this everyone would just see a silent bye. When this
	// fires, the per-team loop below skips its bye-day notices (isAllStarSim).
	const allStars = simAllStars(changeset, season);
	const isAllStarSim = allStars !== undefined;
	if (allStars) {
		const allStarGames = changesToValues(changeset, "games").filter(
			(game) =>
				game?.season === season &&
				isAllStarGame(game.teams?.[0]?.tid, game.teams?.[1]?.tid),
		);
		if (
			allStarGames.length === 0 ||
			!allStarGames.every(({ gid }) => alreadyTold(gid))
		) {
			notifications.push(
				waitingFor(
					{
						title: withDate(gamesDateLabel(allStarGames), "All-Star Weekend"),
						body: allStarBody(allStars),
						targetTids: null,
						path: "all_star/history",
						post: {
							title: withDate(gamesDateLabel(allStarGames), "All-Star Weekend"),
							text: allStarBody(allStars),
						},
					},
					allStarGames,
				),
			);
		}
		for (const { gid } of allStarGames) {
			told?.add(toldGame(gid));
		}
	}

	// During the playoffs, EVERY device gets the bracket - eliminated teams and
	// teams with an off day included, as ONE room-wide notification (not one
	// copy per team, and not gated on being alive in the bracket). Teams that
	// played also get their own detailed game result below.
	if (phase === PHASE.PLAYOFFS && games.length > 0) {
		let playoffSeries;
		try {
			playoffSeries = await idb.cache.playoffSeries.get(season);
		} catch {
			// Best effort - the per-team results below still go out.
		}

		// During the play-in tournament (currentRound === -1) the games are
		// single-elimination, not series, so show that day's scoreboard.
		// Otherwise show the current round's series scores.
		if (playoffSeries?.currentRound === -1) {
			const body = dayGameScores(games, teamById);
			if (body) {
				notifications.push(
					waitingFor(
						{
							title: withDate(gamesDateLabel(games), "Play-in scores"),
							body,
							targetTids: null,
							path: "playoffs",
							// (The same games are on the scoreboard there.)
							...(discord ? { post: false } : {}),
						},
						games,
					),
				);
			}
		} else if (playoffSeries) {
			const series = playoffSeriesScores(playoffSeries, teamById, games);
			if (series) {
				notifications.push(
					waitingFor(
						{
							title: withDate(gamesDateLabel(games), "Playoff scores"),
							body: series.text,
							targetTids: null,
							path: "playoffs",
							...(series.rows ? { rows: series.rows } : {}),
							post: {
								title: withDate(gamesDateLabel(games), "Playoff scores"),
								text: series.text,
							},
						},
						games,
					),
				);
			}
		}
	}

	// The day's full slate, for a team that didn't play: the most recent day in
	// this changeset is the one the notice is about ("no game today, here's what
	// everyone else did"). Legacy games have no `day`, so fall back to standings.
	const slateDay = games.reduce<number | undefined>((latest, game) => {
		const { day } = game;
		if (day === undefined) {
			return latest;
		}
		return latest === undefined || day > latest ? day : latest;
	}, undefined);
	// (The rest of a day told already, in a changeset of its own.)
	const freshGames = games.some(({ gid }) => !added.has(gid));
	const slateTeams = await daysTeams(season, slateDay);
	const slatePath =
		slateDay === undefined
			? "standings"
			: `daily_schedule/${season}/${slateDay}`;

	// The day's own recap, for a team that didn't play: its headline and the
	// line under it say what the night was, which a column of final scores
	// never did. Built once and only when somebody actually has a bye - it
	// runs the recap engine over the whole slate.
	//
	// A filed "Day in the League" note wins over the generated one, same as the
	// daily schedule page. The note lives on the day's lowest-gid game.
	let dayRecapChecked = false;
	let dayRecapParts: RecapNotification = {};
	const getDayRecap = async (): Promise<RecapNotification> => {
		if (dayRecapChecked) {
			return dayRecapParts;
		}
		dayRecapChecked = true;
		if (slateDay === undefined) {
			return dayRecapParts;
		}
		try {
			const dayGames = games.filter((game) => game.day === slateDay);
			const anchor =
				dayGames.length > 0
					? dayGames.reduce((a, b) => (a.gid <= b.gid ? a : b))
					: undefined;
			const filed = (anchor as { dayNote?: string } | undefined)?.dayNote;
			if (filed) {
				dayRecapParts = recapNotificationParts(filed);
				return dayRecapParts;
			}
			const { dayRecap } = await getAutoRecapsForDay({
				season,
				day: slateDay,
			});
			dayRecapParts = recapNotificationParts(dayRecap);
		} catch (error) {
			// A recap that won't build is not a reason to drop the notification -
			// the scoreboard fallback below still says what happened.
			console.error("Day recap for notification failed", error);
		}
		return dayRecapParts;
	};

	if (discord && games.length > 1) {
		notifications.push(...scoreboards(games, teamById));
	}

	// (Discord has a post for every team, whoever runs it: the computer's teams'
	// news goes there, and to nobody's phone.)
	const newsTids = discord
		? teams.filter((t) => !t.disabled).map((t) => t.tid)
		: userTids;
	for (const tid of newsTids) {
		const isUser = userTids.includes(tid);
		const team = teamById.get(tid);
		const teamName = team ? `${team.region} ${team.name}` : "your team";
		const abbrev = team?.abbrev;
		// The team's game log for this season (box score of a specific game is
		// appended below when there's exactly one game).
		const gameLogPath = abbrev ? `game_log/${abbrev}/${season}` : "standings";

		const teamGames = games
			.filter(
				(game) =>
					(game.won.tid === tid || game.lost.tid === tid) &&
					!alreadyTold(game.gid),
			)
			.sort((a, b) => a.gid - b.gid);

		// No game for this team in this span - a bye. Only worth mentioning during
		// a regular-season phase (your team had an off day while others played); in
		// the playoffs the room-wide bracket above covers it, and in the offseason
		// nobody plays, so stay silent - the phase-change notification already
		// covered the advance. During All-Star Weekend the room-wide All-Star
		// notification above already covers everyone, so skip the bye notice.
		// Nor is there a bye where no pro game was played at all: a date only
		// college plays on (the All-Star break, holidays).
		if (teamGames.length === 0) {
			if (
				isUser &&
				!fromServer &&
				!isAllStarSim &&
				games.length > 0 &&
				slateTeams.over &&
				!slateTeams.tids.has(tid) &&
				(freshGames || !told?.has(toldBye(season, slateDay, tid))) &&
				phase !== PHASE.PLAYOFFS &&
				GAME_PHASES.has(phase)
			) {
				// THE HEADLINE IS THE TITLE. A phone renders the title bold and
				// never truncates it, so the night's news goes there and the
				// story's first line goes under it. Spending the title on "Bye
				// day for the Celtics" said something the reader already knew
				// and pushed the actual news down a line.
				const recap = await getDayRecap();
				const around =
					recap.body ?? biggestGamesText(games, teamById, MAX_BYE_DAY_GAMES);
				if (around === undefined) {
					continue;
				}
				told?.add(toldBye(season, slateDay, tid));
				notifications.push(
					waitingFor(
						{
							// Without a recap there is no headline to lead with, so the
							// scoreboard fallback keeps the label it always had.
							title: withDate(
								gamesDateLabel(
									slateDay === undefined
										? games
										: games.filter((game) => game.day === slateDay),
								),
								recap.title ?? `Bye day for the ${team?.name ?? "team"}`,
							),
							body: around,
							targetTids: [tid],
							// The body is about everyone else's games, so open the slate
							// they were played on rather than the standings.
							path: slatePath,
						},
						games,
					),
				);
			}
			continue;
		}

		for (const { gid } of teamGames) {
			told?.add(toldGame(gid));
		}

		const wins = teamGames.filter((game) => game.won.tid === tid).length;
		const losses = teamGames.length - wins;

		// Best-effort season record ("now 25-12").
		let seasonRecord = "";
		try {
			const teamSeason = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsBySeasonTid",
				[season, tid],
			);
			if (teamSeason) {
				seasonRecord = ` (now ${teamSeason.won}-${teamSeason.lost})`;
			}
		} catch {
			// Ignore - the record is a nicety, not essential.
		}

		let title: string;
		let channelTitle: string;
		let color = tid;
		let body: string;
		let channelBody: string | undefined;
		let path = gameLogPath;
		if (teamGames.length === 1) {
			// Single game (a day sim): an ESPN-style final-score headline is the
			// title (winner first), and the top TWO performers from each team - each
			// tagged with its team abbrev - are the body. Deep-link to the box score.
			const game = teamGames[0]!;
			const winner = teamById.get(game.won.tid);
			const loser = teamById.get(game.lost.tid);
			const winnerRec = await recordOf(game.won.tid);
			const loserRec = await recordOf(game.lost.tid);
			const separator = scoreSeparator(game);
			// (Their records go under it: in the title, a phone cut the score off.)
			title = `${headlineName(winner)} ${game.won.pts} ${separator} ${headlineName(loser)} ${game.lost.pts}`;
			channelTitle = title;
			color = game.won.tid;
			const records =
				winnerRec !== "" && loserRec !== ""
					? `${headlineName(winner)} ${winnerRec}, ${headlineName(loser)} ${loserRec}`
					: undefined;

			if (abbrev) {
				path = `game_log/${abbrev}/${season}/${game.gid}`;
			}

			const winnerPlayers = game.teams.find(
				(t: any) => t.tid === game.won.tid,
			)?.players;
			const loserPlayers = game.teams.find(
				(t: any) => t.tid === game.lost.tid,
			)?.players;
			const labeled = (ab: string | undefined, p: any): string | undefined => {
				const line = statLine(p);
				return line ? (ab ? `${ab} ${line}` : line) : undefined;
			};
			const lines = [
				...topScorers(winnerPlayers, 2).map((p) => labeled(winner?.abbrev, p)),
				...topScorers(loserPlayers, 2).map((p) => labeled(loser?.abbrev, p)),
			].filter((l): l is string => l !== undefined);

			// Fall back to restating the score if there's no usable box score
			// (e.g. a non-basketball league where Game Score doesn't apply).
			const details = [...(records ? [records] : []), ...lines].join("\n");
			body =
				lines.length > 0
					? details
					: `Final: ${headlineName(winner)} ${game.won.pts} ${separator} ${headlineName(loser)} ${game.lost.pts}.`;
			channelBody = details;
		} else {
			// Multiple games: the record is the title; detailed blocks for the first
			// few games are the body, then a count of any remainder.
			const went = `${teamName} went ${wins}-${losses} ${period}${seasonRecord}`;
			title = `Your ${went}`;
			channelTitle = went;
			const blocks = teamGames
				.slice(0, MAX_DETAILED_GAMES)
				.map((game) => gameBlock(game, tid, teamName, teamById));
			body = blocks.join("\n\n");
			if (teamGames.length > MAX_DETAILED_GAMES) {
				body += `\n…and ${teamGames.length - MAX_DETAILED_GAMES} more.`;
			}
		}

		const dateLabel = gamesDateLabel(teamGames);
		notifications.push(
			waitingFor(
				{
					title: withDate(dateLabel, title),
					body,
					targetTids: isUser ? [tid] : [],
					path,
					post: {
						title: withDate(dateLabel, channelTitle),
						body: channelBody ?? body,
						color,
						teams: [tid],
						// (Several games are on a scoreboard: see scoreboards.)
						...(games.length > 1 ? { feed: false } : {}),
					},
				},
				teamGames,
			),
			...(await teamNews(tid, teamGames)),
		);
	}

	if (slateTeams.over) {
		const latest = games.find((game) => game.day === slateDay);
		if (latest) {
			notifications.push(...(await weekNews(newsTids, latest)));
		}
	}

	if (collegeGames.length > 0 && memberSchools) {
		try {
			notifications.push(
				...(await buildSchoolGameNotifications(
					collegeGames,
					await memberSchools(),
					period,
					season,
				)),
			);
		} catch (error) {
			// The pros' pushes still go out.
			console.error("School game notifications failed", error);
		}
	}

	return notifications;
};

// Every score of a day, for the league's Discord: "Celtics 110 vs. Lakers 86",
// and who had the best nights.
const scoreboards = (
	games: Game[],
	teamById: Map<number, { abbrev?: string; name?: string }>,
): SyncNotification[] => {
	const nameOf = (tid: number) => headlineName(teamById.get(tid));
	// (A phone shows the first few: the friends' own games.)
	const userTids = g.get("userTids");
	const isFriends = ({ won, lost }: Game) =>
		userTids.includes(won.tid) || userTids.includes(lost.tid);
	const byDay = Map.groupBy(games, (game) => gamesDateLabel([game]));
	// (After a long sim, its last week's.)
	return [...byDay].slice(-7).map(([label, dayGames]) => {
		const rows = [...dayGames]
			.sort(
				(a, b) => Number(isFriends(b)) - Number(isFriends(a)) || a.gid - b.gid,
			)
			.map((game) => ({
				gids: [game.gid],
				text: `${nameOf(game.won.tid)} ${game.won.pts} ${scoreSeparator(game)} ${nameOf(game.lost.tid)} ${game.lost.pts}`,
				best: game.teams.flatMap((t) =>
					topScorers(t.players, 1).flatMap((p) => {
						const line = statLine(p);
						return line
							? {
									score: helpers.gameScore(p),
									line: `${teamById.get(t.tid)?.abbrev ?? ""} ${line}`.trim(),
								}
							: [];
					}),
				),
			}));
		const post = postOfRows(
			label === undefined ? "Scores" : `${label} scores`,
			rows,
		);
		return waitingFor(
			{ title: post.title, body: post.text, targetTids: [], post, rows },
			dayGames,
		);
	});
};

// ---- Transaction-style descriptions (trade / signing / draft) ----------------
//
// These read whole-record changesets to narrate a move like a news blurb. For a
// standard 2-team trade the direction is recoverable: an asset's new tid is its
// destination, and (there being two teams) it came from the other one.

// Later-round picks only ping a team for its OWN picks; at most this many from
// one changeset so a full-draft sim doesn't fire dozens of pushes. (Every
// first-round pick is announced regardless - see buildDraftNotifications.)
const MAX_DRAFT_PICK_NOTIFS = 10;

type TeamInfo = { region: string; name: string; abbrev?: string };

const teamsById = async (): Promise<Map<number, TeamInfo>> => {
	const teams = await idb.cache.teams.getAll();
	return new Map(teams.map((t) => [t.tid, t]));
};

const teamLabel = (teamById: Map<number, TeamInfo>, tid: number): string => {
	const t = teamById.get(tid);
	return t ? `${t.region} ${t.name}` : "a team";
};

const playerName = (p: any): string =>
	`${p.firstName ?? ""} ${p.lastName ?? ""}`.trim() || "a player";

const currentRating = (p: any): any =>
	Array.isArray(p.ratings) ? p.ratings.at(-1) : undefined;

const changesToValues = (changeset: Changeset, store: string): any[] =>
	changeset.changes
		.filter((change) => change.store === store && change.type === "put")
		.map((change) => (change as { value: any }).value);

// A move told to the whole room, one of possibly many in a row: a phone gets
// each, and the league's Discord one post with all of them.
const toEverybody = (
	title: string,
	several: string,
	body: string,
	p?: { pid?: number; tid: number; firstName: string; lastName: string },
): SyncNotification => ({
	title,
	body,
	targetTids: null,
	path: typeof p?.pid === "number" ? `player/${p.pid}` : undefined,
	post: {
		title: body,
		several,
		color: p?.tid,
		...(p ? { teams: [p.tid] } : {}),
		...(typeof p?.pid === "number"
			? { players: [{ pid: p.pid, name: playerName(p) }] }
			: {}),
	},
});

// "The LA Lakers sign New Guy (80/85, PG) to a 3-year, $45M contract."
const signingBody = (
	p: any,
	teamById: Map<number, TeamInfo>,
	verb: string,
): string => {
	const rating = currentRating(p);
	const ovr = rating?.ovr;
	const pot = rating?.pot;
	const pos = rating?.pos;
	// A contract signed after the trade deadline doesn't start until NEXT
	// season, so its length is measured from then. This is the same base
	// generateContractOptions uses to turn a length into an expiration year;
	// measuring from g.get("season") counted the just-finished season as a
	// contract year, so a 2005-2009 deal re-signed in 2004 pushed as "6-year".
	const baseSeason =
		g.get("season") - (g.get("phase") <= PHASE.AFTER_TRADE_DEADLINE ? 1 : 0);
	const contract = contractSummaryOfRecord(p);
	const years = Math.max(1, (contract?.exp ?? baseSeason + 1) - baseSeason);
	// Total contract value, formatted so a sub-$1M deal reads as "$350k" instead
	// of rounding down to "$0M". contract.amount is in thousands, so dividing by
	// 1000 puts it in the millions that formatCurrencyBase expects.
	const totalValueM = ((contract?.amount ?? 0) * years) / 1000;
	const totalStr = helpers.formatCurrencyBase(
		g.get("currencyFormat"),
		totalValueM,
		"M",
	);
	const ratingStr = ratingPair(ovr, pot, { exact: exactForAll(p) });
	const parenParts = [ratingStr, pos].filter(Boolean).join(", ");
	const who = parenParts ? `${playerName(p)} (${parenParts})` : playerName(p);
	return `The ${teamLabel(teamById, p.tid)} ${verb} ${who} to a ${years}-year, ${totalStr} contract.`;
};

// A free-agent signing blurb (event type "freeAgent"), or undefined if this
// isn't a single player joining a single team. Re-signings are handled
// separately (describeReSignings) so we can gate them on potential.
const describeSigning = (
	changeset: Changeset,
	teamById: Map<number, TeamInfo>,
): SyncNotification | undefined => {
	// A genuine signing logs a freeAgent event alongside the player write.
	// Without one, a lone player record change is just an EDIT (God Mode, a
	// ratings/face tweak, a note/watch toggle) - which must NOT push. Also
	// separates a signing from a one-sided trade.
	const events = changesToValues(changeset, "events");
	if (events.some((e) => e && e.type === "trade")) {
		return undefined;
	}
	if (!events.some((e) => e && e.type === "freeAgent")) {
		return undefined;
	}

	// Picks moving means it's trade territory, not a signing.
	if (changesToValues(changeset, "draftPicks").length > 0) {
		return undefined;
	}

	// A school's signing (a recruit's, a walk-on's) is the college level's
	// news: no pro team, no pro contract to announce.
	const joining = changesToValues(changeset, "players").filter(
		(p) => typeof p.tid === "number" && p.tid >= 0 && !isSchoolTid(p.tid),
	);
	if (joining.length !== 1) {
		return undefined;
	}

	const p = joining[0];
	if (!contractSummaryOfRecord(p)) {
		return undefined;
	}
	return toEverybody(
		"Signing",
		"Signings",
		signingBody(p, teamById, "sign"),
		p,
	);
};

// Only re-signings of players with real upside are worth a push.
const RESIGN_MIN_POT = 60;

// One notification per re-signed player with pot >= RESIGN_MIN_POT. Handles a
// bulk "re-sign all" (each reSigned event names its player), and stays quiet for
// low-upside re-signs so the phase doesn't spam everyone's phone.
const describeReSignings = (
	changeset: Changeset,
	teamById: Map<number, TeamInfo>,
): SyncNotification[] => {
	const pids = new Set<number>();
	for (const e of changesToValues(changeset, "events")) {
		if (e && e.type === "reSigned" && Array.isArray(e.pids)) {
			for (const pid of e.pids) {
				if (typeof pid === "number") {
					pids.add(pid);
				}
			}
		}
	}
	if (pids.size === 0) {
		return [];
	}

	const byPid = new Map<number, any>();
	for (const p of changesToValues(changeset, "players")) {
		if (typeof p?.pid === "number") {
			byPid.set(p.pid, p);
		}
	}

	const out: SyncNotification[] = [];
	for (const pid of pids) {
		const p = byPid.get(pid);
		if (
			!p ||
			typeof p.tid !== "number" ||
			p.tid < 0 ||
			// A school's re-signing (his NIL for next season) is college news.
			isSchoolTid(p.tid) ||
			!contractSummaryOfRecord(p)
		) {
			continue;
		}
		const pot = currentRating(p)?.pot;
		if (typeof pot !== "number" || pot < RESIGN_MIN_POT) {
			continue;
		}
		out.push(
			toEverybody(
				"Re-signing",
				"Re-signings",
				signingBody(p, teamById, "re-sign"),
				p,
			),
		);
	}
	return out;
};

// Pids actually drafted IN this changeset, per its draft events. This is the
// authoritative "a pick just happened" signal: a rookie's player RECORD keeps
// matching draft-shaped predicates all offseason (draft.year === season, still
// on the drafting team), so any later changeset that happens to carry the
// record (a phase change, a free-agency day adjusting contracts) would
// otherwise re-announce the pick - hours later, and once per changeset that
// touched the record.
export const draftedPidsFromEvents = (changeset: Changeset): Set<number> => {
	const pids = new Set<number>();
	for (const e of changesToValues(changeset, "events")) {
		if (e && e.type === "draft" && Array.isArray(e.pids)) {
			for (const pid of e.pids) {
				if (typeof pid === "number") {
					pids.add(pid);
				}
			}
		}
	}
	return pids;
};

// One notification per pick made in this changeset (per its draft events).
const buildDraftNotifications = (
	changeset: Changeset,
	teamById: Map<number, TeamInfo>,
	draftedPids: Set<number>,
): SyncNotification[] => {
	const season = g.get("season");
	const numActiveTeams = g.get("numActiveTeams");
	const userTids = g.get("userTids");

	const allPicks = changesToValues(changeset, "players")
		.filter(
			(p) =>
				draftedPids.has(p.pid) &&
				p.draft &&
				p.draft.year === season &&
				p.draft.round >= 1 &&
				p.draft.pick >= 1 &&
				p.tid === p.draft.tid &&
				p.tid >= 0,
		)
		.sort(
			(a, b) => a.draft.round - b.draft.round || a.draft.pick - b.draft.pick,
		);

	// Announce EVERY first-round pick to the whole room (the headline of the
	// draft). In later rounds, only ping someone for their OWN picks, so a "sim to
	// end" doesn't blast the room with 60+ pushes.
	const picks = allPicks.filter(
		(p) => p.draft.round === 1 || userTids.includes(p.tid),
	);

	// Allow a full first round through (all of it is worth announcing); the cap
	// only trims a deluge of later-round picks.
	const maxNotifs = Math.max(MAX_DRAFT_PICK_NOTIFS, numActiveTeams);

	const out: SyncNotification[] = [];
	for (const p of picks.slice(0, maxNotifs)) {
		const overall = (p.draft.round - 1) * numActiveTeams + p.draft.pick;
		const rating = currentRating(p);
		const ovr = p.draft.ovr ?? rating?.ovr;
		const pot = p.draft.pot ?? rating?.pot;
		const pos = rating?.pos;
		const ratingPartText = ratingPair(ovr, pot, {
			// (His draft-day numbers are the scouting report.)
			exact: g.get("hideRatingsOnesDigitExceptProspects") || exactForAll(p),
		});
		const ratingPart = ratingPartText
			? ` (${ratingPartText.replace("/", ", ")})`
			: "";
		const posPart = pos ? `, ${pos}` : "";
		// His school by its name, not its nickname (proCollege.ts collegeLine).
		const college = collegeLine(p);
		const collegePart =
			college !== "" && college !== "None" ? ` from ${college}` : "";
		out.push(
			toEverybody(
				"Draft pick",
				"Draft picks",
				`With the ${helpers.ordinal(overall)} pick in the ${season} draft, the ${teamLabel(teamById, p.tid)} select ${playerName(p)}${ratingPart}${posPart}${collegePart}.`,
				p,
			),
		);
	}
	if (picks.length > maxNotifs) {
		out.push(
			toEverybody(
				"Draft",
				"Draft picks",
				`…and ${picks.length - maxNotifs} more picks.`,
			),
		);
	}
	return out;
};

// EVERY trade in this changeset, narrated from its trade EVENT (which carries
// both teams and exactly what each RECEIVED). Event-based so it works for a
// changeset with MULTIPLE trades and - crucially - for CPU-vs-CPU trades that
// happen INSIDE a sim day, which the record-based path never reached because a
// sim short-circuits to game summaries. Every trade gets a ping, human or not.
const MAX_TRADE_NOTIFS = 6;
const describeTradesFromEvents = async (
	changeset: Changeset,
	{ discord, fromServer }: Pick<NotificationOpts, "discord" | "fromServer">,
): Promise<SyncNotification[]> => {
	const events = changesToValues(changeset, "events").filter(
		(e) =>
			e &&
			e.type === "trade" &&
			Array.isArray(e.tids) &&
			Array.isArray(e.teams) &&
			e.teams.length === e.tids.length,
	);
	if (events.length === 0) {
		return [];
	}

	// Traded players' records ride in the same changeset: who the biggest name
	// in it is.
	const playerByPid = new Map<number, any>();
	for (const p of changesToValues(changeset, "players")) {
		if (typeof p?.pid === "number") {
			playerByPid.set(p.pid, p);
		}
	}

	// Straight to THIS trade's summary. The eid survives the trip: an event
	// row carries its own `eid` (keyPath), and a receiver applies the row
	// verbatim, so the author's key is the key it lands under. Falls back to
	// the filtered transaction list if the event somehow has no eid, and
	// tradeSummary itself renders an error rather than the wrong page if the
	// eid doesn't resolve to a trade.
	const allTradesPath = `transactions/all/${g.get("season")}/trade`;
	const tradePath = (eid: unknown) =>
		typeof eid === "number" ? `trade_summary/${eid}` : allTradesPath;

	const out: SyncNotification[] = [];
	let shown = 0;
	for (const e of events) {
		// (Past those, in Discord only: whoever follows the team is told.)
		if (shown >= MAX_TRADE_NOTIFS && !discord) {
			break;
		}
		const notices = (
			await tradeNotices(e as TradeEvent, playerByPid, tradePath(e.eid))
		).map((n) =>
			fromServer && !n.targetTids?.some((tid) => e.tids.includes(tid))
				? { ...n, targetTids: [] }
				: n,
		);
		if (notices.length > 0 && shown < MAX_TRADE_NOTIFS) {
			out.push(...notices);
			shown += 1;
		} else {
			out.push(
				...notices.flatMap((n) => (n.post ? { ...n, targetTids: [] } : [])),
			);
		}
	}
	const more = events.length - shown;
	if (more > 0) {
		out.push({
			title: "Trades",
			body: `…and ${more} more ${more === 1 ? "trade" : "trades"}.`,
			targetTids: null,
			...(discord ? { post: false } : {}),
			// A roll-up of several trades has no single summary to open.
			path: allTradesPath,
		});
	}
	return out;
};

// The draft lottery result, if this changeset landed one: the top of the order
// (who won the #1 pick, then 2-4). Fires wherever the result is written -
// advancing past the lottery, or a manual reveal.
const describeLottery = (
	changeset: Changeset,
	teamById: Map<number, TeamInfo>,
): SyncNotification[] => {
	const result = changesToValues(changeset, "draftLotteryResults").find(
		(r) =>
			r &&
			Array.isArray(r.result) &&
			r.result.some((x: any) => typeof x?.pick === "number"),
	);
	if (!result) {
		return [];
	}
	const ranked = [...result.result]
		.filter((x: any) => typeof x.pick === "number")
		.sort((a: any, b: any) => a.pick - b.pick)
		.slice(0, 4);
	if (ranked.length === 0) {
		return [];
	}
	const winner = ranked[0];
	const season = result.season ?? g.get("season");
	const lines = ranked.map(
		(x: any) => `${x.pick}. ${teamLabel(teamById, x.tid)}`,
	);
	const won = `The ${teamLabel(teamById, winner.tid)} won the #1 pick!`;
	return [
		{
			title: `${season} draft lottery results`,
			body: [won, ...lines].join("\n"),
			targetTids: null,
			path: "draft_lottery",
			post: { title: won, text: lines.join("\n") },
		},
	];
};

// Paused no longer, or past a pick whose time ran out (draftNight.ts).
const draftWentOn = (changeset: Changeset) =>
	changesToValues(changeset, "gameAttributes").some(
		(row) => row.key === "draftNow" && row.value === "started",
	) || changesToValues(changeset, "draftPicks").some((dp) => dp.skipped);

// If a user team is now on the clock in the draft, a targeted "you're up" ping
// for that team, and one for each whose pick has come close. Evaluated AFTER the changeset applied, so getOrder() reflects
// the post-pick state - the first remaining pick is whoever is up next. Only
// called when this changeset made picks or started the draft, so a random
// mid-draft change (a trade, a note) doesn't re-ping.
const buildOnTheClockNotifications = async (
	changeset: Changeset,
	{ fromServer, discord }: NotificationOpts,
): Promise<SyncNotification[]> => {
	const phase = g.get("phase");
	if (phase !== PHASE.DRAFT && phase !== PHASE.FANTASY_DRAFT) {
		return [];
	}
	if (await draftHeld()) {
		return [];
	}

	let order;
	try {
		order = await getOrder();
	} catch {
		return [];
	}
	const next = order[0];
	if (!next) {
		return [];
	}
	// (As it starts, everybody has come from nowhere near.)
	const draftPicks = changesToValues(changeset, "draftPicks");
	const made =
		draftedPidsFromEvents(changeset).size +
		draftPicks.filter((dp) => dp.skipped).length;
	const isStart =
		newPhaseFromChangeset(changeset) === phase ||
		order.length === g.get("numDraftPicksCurrent");
	const away = await picksAwayNews(order, isStart ? Infinity : made);
	if (!g.get("userTids").includes(next.tid)) {
		return away;
	}

	const overall = (next.round - 1) * g.get("numActiveTeams") + next.pick;
	return [
		...(await onTheClockNews(overall, next.tid, { fromServer, discord })),
		...away,
	];
};

// Turn a locally-produced changeset into push notifications for the room, or an
// empty array if nothing is worth a ping. Called on the device that made the
// change (its app is open), so `g` and the cache already reflect the post-action
// state.
//
// Sims (host only) produce a detailed, per-team summary each. A sim that lands
// on a human-decision phase is announced as "your turn" to everyone instead.
// A discrete roster move (trade/signing/cut) touches only a handful of records.
// Anything bigger is a bulk operation (a sim, season progression, a new draft
// class, etc.) and must not be mistaken for a trade.
const MAX_ROSTER_MOVE_CHANGES = 30;

// Everything that only writes NOTES. These rewrite whole game/player/team-season
// records, so by shape they are indistinguishable from a sim or a roster move -
// the label is the only thing that tells them apart. The batch recap filers
// belong here for exactly the reason setNote does, and more urgently: a pass
// covers a whole league, so it lands dozens of player rows at once and used to
// be a hair's breadth from being announced as a trade.
const NOTE_ONLY_LABELS = new Set([
	"main.setNote",
	"main.fileTeamSeasonRecaps",
	"main.filePlayerSeasonRecaps",
	"main.clearPlayerSeasonRecaps",
	"main.clearNotes",
]);

// `turn`: the phase the league went on to, where it did. (Told last: the news
// is what came before it.)
type BaseNotifications = {
	news: SyncNotification[];
	turn?: SyncNotification[];
};

const buildBaseNotifications = async (
	label: string,
	changeset: Changeset,
	{ isHost, ...opts }: NotificationOpts,
): Promise<BaseNotifications> => {
	// Note edits (filing an AI game recap, player/game notes, etc.) rewrite whole
	// game/player records, which would otherwise look like a sim. The note still
	// syncs so everyone sees it - it just never triggers a push.
	if (NOTE_ONLY_LABELS.has(label)) {
		return { news: [] };
	}

	// A sim is told by its CONTENT, never its label: the games it played (or the
	// end of a day whose games went out as they tipped - withDaysGames), or a
	// free agency day counted off. Sims arrive via several actions (playMenu.day,
	// but also actions.simToGame, live games, etc.), and a sim's writes can go up
	// in more than one changeset - whatever call finishes while it runs takes
	// what is written so far (afterAction). The rest, under the sim's own label,
	// has no games in it and no news: read as a day by its label, it told every
	// team "Bye day ... No other games recently" right after the day's real push
	// (Alex, 2026-12-23).
	const withDay = await withDaysGames(changeset, g.get("season"));
	changeset = withDay.changeset;
	const isSim = changeset.changes.some(
		(change) =>
			change.type === "put" &&
			(change.store === "games" ||
				(change.store === "gameAttributes" &&
					change.id === "daysLeft" &&
					g.get("phase") === PHASE.FREE_AGENCY)),
	);

	const newPhase = newPhaseFromChangeset(changeset);

	// Draft picks made this changeset - announced per pick to the whole room.
	// Checked FIRST, before the sim/phase branches, because the simmer advances
	// CPU picks via playMenu.onePick / untilEnd (which look like sims), and the
	// final pick lands in AFTER_DRAFT (a phase change). Detected by the DRAFT
	// EVENTS in the changeset, not by player-record shape - a rookie's record
	// keeps looking "just drafted" all offseason, and shape-detection made every
	// later changeset touching it (phase changes, free-agency days) re-announce
	// the pick.
	const draftedPids = draftedPidsFromEvents(changeset);
	if (draftedPids.size > 0) {
		const draftNotifications = buildDraftNotifications(
			changeset,
			await teamsById(),
			draftedPids,
		);
		if (draftNotifications.length > 0) {
			return { news: draftNotifications };
		}
	}

	if (isSim) {
		// Non-host devices shouldn't be simming; if they somehow do, stay quiet so
		// the room doesn't get duplicate sim announcements.
		if (!isHost) {
			return { news: [] };
		}
		const simNews = () =>
			buildSimNotifications(label, changeset, withDay.added, opts);
		// Crossing into a new phase is the salient thing - announce it (free agency
		// lists the top FAs, etc.) instead of per-team game summaries for this tick.
		// (To the phones. Discord has the day's scores all the same.)
		if (newPhase !== undefined) {
			return {
				news: opts.discord
					? (await simNews()).flatMap((n) =>
							n.post ? { ...n, targetTids: [] } : [],
						)
					: [],
				turn: await buildPhaseChangeNotifications(newPhase),
			};
		}
		return { news: await simNews() };
	}

	// A manual phase advance (not via a sim).
	if (newPhase !== undefined) {
		return {
			news: [],
			turn: await buildPhaseChangeNotifications(newPhase),
		};
	}

	// What's left of a sim, its games already told: nobody's roster move.
	if (label.startsWith("playMenu.")) {
		return { news: [] };
	}

	// Re-signings (only notable players ping). Handled before the small-changeset
	// block below because a "re-sign all" can be large; a re-sign event is a clear
	// signal on its own. If it's re-signs but none clear the pot bar, stay silent.
	if (
		changesToValues(changeset, "events").some((e) => e && e.type === "reSigned")
	) {
		return { news: describeReSignings(changeset, await teamsById()) };
	}

	// Only classify small changesets as trades/signings/roster moves. A bulk
	// change with no games and no phase shift (e.g. end-of-season player
	// progression) would otherwise trip the "players on 2+ teams" heuristic.
	if (changeset.changes.length <= MAX_ROSTER_MOVE_CHANGES) {
		const teamById = await teamsById();

		const signing = describeSigning(changeset, teamById);
		if (signing) {
			return { news: [signing] };
		}
	}

	return { news: [] };
};

// Public entry: the base notifications PLUS the always-on ones that must fire
// regardless of how the change arrived - every trade (human or CPU-vs-CPU, even
// mid-sim) and the draft lottery result. These ride ALONGSIDE the base (an AI
// trade inside a sim day still gets its own ping on top of the game summaries),
// one for each title+body.
export const buildNotifications = async (
	label: string,
	changeset: Changeset,
	opts: NotificationOpts,
): Promise<SyncNotification[]> => {
	if (NOTE_ONLY_LABELS.has(label)) {
		return [];
	}

	const teamById = await teamsById();

	// The draft lottery push is HELD while its reveal is animating (see
	// beginLotteryReveal): firing "X won the #1 pick!" the instant the result is
	// written would spoil the pick-by-pick reveal on everyone's phone. It's
	// released once the reveal finishes (endLotteryReveal).
	const lotteryNotifs = describeLottery(changeset, teamById);
	const holdLottery = lotteryNotifs.length > 0 && isLotteryRevealActive();
	if (holdLottery) {
		holdLotteryNotifications(lotteryNotifs);
	}

	const extras = [
		...(holdLottery ? [] : lotteryNotifs),
		...(await describeTradesFromEvents(changeset, opts)),
		// (A league's own server has its own: faSettle.ts.)
		...(isServed()
			? []
			: changesToValues(changeset, "faDayResults").flatMap(faBoardNews)),
	];
	const clock: SyncNotification[] = [];

	// "You're on the clock" whenever picks were just made (the order advanced) or
	// the draft just started (someone is up for the first time).
	const newPhase = newPhaseFromChangeset(changeset);
	if (
		draftedPidsFromEvents(changeset).size > 0 ||
		newPhase === PHASE.DRAFT ||
		newPhase === PHASE.FANTASY_DRAFT ||
		draftWentOn(changeset)
	) {
		clock.push(...(await buildOnTheClockNotifications(changeset, opts)));
	}

	const { news, turn = [] } = await buildBaseNotifications(
		label,
		changeset,
		opts,
	);
	// (What the game itself has news of, past what the phones are told.)
	const more = opts.discord
		? [
				...(await eventPosts(
					changesToValues(changeset, "events"),
					news,
					opts.told,
				)),
				...(await championPosts(changeset, opts.told)),
			]
		: [];

	// The same words are one message, to everybody any of them was for: two GMs
	// who played each other have the one score.
	const merged = new Map<string, SyncNotification>();
	for (const n of [...news, ...more, ...extras, ...turn, ...clock]) {
		const key = `${n.title}\u0000${n.body}`;
		const same = merged.get(key);
		merged.set(
			key,
			same
				? {
						...same,
						targetTids:
							same.targetTids && n.targetTids
								? [...new Set([...same.targetTids, ...n.targetTids])]
								: null,
						post:
							same.post && n.post
								? {
										...same.post,
										teams: [
											...new Set([
												...(same.post.teams ?? []),
												...(n.post.teams ?? []),
											]),
										],
									}
								: same.post || n.post,
					}
				: n,
		);
	}
	return [...merged.values()];
};
