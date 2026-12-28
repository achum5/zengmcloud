// WHAT ONLY THE LEAGUE'S DISCORD GETS (discord.ts): the game's own news of
// every team and player, past what the phones are told (notifications.ts), and
// the standings and the bracket, which are posts kept up to date.

import { isCollegeEvent } from "../../../common/college.ts";
import { PHASE } from "../../../common/constants.ts";
import type { EventBBGM, PlayoffSeries } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { clockGamesLiveTill } from "../../util/clockGames.ts";
import { formatEventText } from "../../util/formatEventText.ts";
import { g, helpers } from "../../util/index.ts";
import { liveGamesTold } from "../../util/liveGameGate.ts";
import { getLiveShown } from "../../util/liveGameShown.ts";
import { stripHtml } from "../../util/recapText.ts";
import { currentPlaces } from "../../util/standingsPlaces.ts";
import { getPlayoffsByConf } from "../season/getPlayoffsByConf.ts";
import type { Changeset } from "./changeset.ts";
import { type Board, PLAYOFFS, STANDINGS } from "./discord.ts";
import type { SyncNotification } from "./notifications.ts";

// --------------------------------------------------------------------- EVENTS

type Kind = {
	// The title of several of them.
	several?: string;
	// Whether it's for everybody, or only for who follows him or his team.
	feed: (event: EventBBGM) => boolean;
	// Whether it's enough to start a post of his own on.
	startsPlayer?: (event: EventBBGM) => boolean;
	// Out only once the games being played live are over.
	fromGame?: true;
};

const always = () => true;
const never = () => false;

const contractAmount = (event: EventBBGM) =>
	"contract" in event ? (event.contract?.amount ?? 0) : 0;
const pastMinimum = (event: EventBBGM) =>
	contractAmount(event) > g.get("minContract");

// (What the friends do themselves is news to the others.)
const byGm = (event: EventBBGM) =>
	event.tids?.some((tid) => g.get("userTids").includes(tid)) === true;

const KINDS: Partial<Record<EventBBGM["type"], Kind>> = {
	playerFeat: {
		several: "Big games",
		feed: (event) => (event.score ?? 0) >= 20,
		fromGame: true,
	},
	award: { several: "Awards", feed: always, fromGame: true },
	// (A series' own games are on the scoreboard.)
	playoffs: {
		several: "Playoff race",
		feed: (event) => event.tids?.length === 1,
		fromGame: true,
	},
	draft: { several: "Draft picks", feed: never },
	freeAgent: { several: "Signings", feed: byGm, startsPlayer: pastMinimum },
	reSigned: { several: "Re-signings", feed: byGm, startsPlayer: pastMinimum },
	release: { several: "Released", feed: byGm, startsPlayer: never },
	rumor: { several: "Rumors", feed: never, startsPlayer: never },
	retired: { several: "Retirements", feed: always, startsPlayer: never },
	hallOfFame: { several: "Hall of Fame", feed: always },
	retiredJersey: { several: "Retired jerseys", feed: always },
	tragedy: { feed: always },
	ageFraud: { feed: always },
	teamRelocation: { feed: always },
	teamRename: { feed: always },
	teamExpansion: { feed: always },
	teamContraction: { feed: always },
};

// The news in these events that nothing in `already` tells.
export const eventPosts = async (
	events: readonly EventBBGM[],
	already: readonly SyncNotification[],
	told: Set<string> | undefined,
): Promise<SyncNotification[]> => {
	// ("Signings 12": this player's, told.)
	const have = new Set(
		already.flatMap(({ post }) =>
			post && post.several
				? (post.players ?? []).map(({ pid }) => `${post.several} ${pid}`)
				: [],
		),
	);
	const out: SyncNotification[] = [];
	const givesAway = await liveGamesTold();
	// (Who won an award before who made a team.)
	const awards = events.filter((event) => event?.type === "award");
	const inOrder = [
		...events.filter((event) => event && event.type !== "award"),
		...awards.sort((a, b) => (b.score ?? 0) - (a.score ?? 0)),
	];
	for (const event of inOrder) {
		const kind = KINDS[event.type];
		if (!kind || isCollegeEvent(event)) {
			continue;
		}
		const key = `event:${event.eid}`;
		if (
			told?.has(key) ||
			event.pids?.some((pid) => have.has(`${kind.several} ${pid}`))
		) {
			continue;
		}
		try {
			const title = stripHtml(await formatEventText(event));
			if (title === "") {
				continue;
			}
			const players = [];
			for (const pid of event.pids ?? []) {
				const p = await idb.cache.players.get(pid);
				if (p) {
					players.push({
						pid,
						name: `${p.firstName} ${p.lastName}`,
						...(kind.startsPlayer?.(event) === false
							? { onlyIfThere: true }
							: {}),
					});
				}
			}
			const gids = givesAway(event);
			const teams = (event.tids ?? []).filter((tid) => tid >= 0);
			told?.add(key);
			out.push({
				title,
				body: "",
				targetTids: [],
				post: {
					title,
					several: kind.several,
					color: teams[0],
					teams,
					players,
					...(kind.feed(event) ? {} : { feed: false }),
				},
				...(gids.length > 0 ? { gids } : {}),
				...(kind.fromGame && event.liveTill !== undefined
					? { notBefore: event.liveTill }
					: {}),
			});
		} catch (error) {
			// The rest still goes out.
			console.error("Event post failed", error);
		}
	}
	return out;
};

// The title, once the last game of the last round is won.
export const championPosts = async (
	{ changes }: Changeset,
	told: Set<string> | undefined,
): Promise<SyncNotification[]> => {
	const season = g.get("season");
	const key = `champions:${season}`;
	const row = changes.findLast(
		(change) =>
			change.type === "put" &&
			change.store === "playoffSeries" &&
			change.id === season,
	) as { value: PlayoffSeries } | undefined;
	const lengths = g.get("numGamesPlayoffSeries", "current");
	const final = row?.value.series[lengths.length - 1]?.[0];
	if (!final?.away || told?.has(key)) {
		return [];
	}
	const [winner, loser] =
		final.home.won > final.away.won
			? [final.home, final.away]
			: [final.away, final.home];
	if (winner.won < helpers.numGamesToWinRound(lengths.length - 1)) {
		return [];
	}
	told?.add(key);
	const teamInfo = g.get("teamInfoCache");
	const { region, name } = teamInfo[winner.tid]!;
	const title = `The ${region} ${name} are the ${season} champions!`;
	const body = `They beat the ${teamInfo[loser.tid]?.name} ${winner.won}-${loser.won} in the finals.`;
	const liveTill = clockGamesLiveTill();
	const last = (await idb.cache.games.getAll()).findLast(
		(game) =>
			game.season === season &&
			game.playoffs &&
			game.won.tid === winner.tid &&
			game.lost.tid === loser.tid,
	);
	return [
		{
			title,
			body,
			targetTids: [],
			post: { title, body, color: winner.tid, teams: [winner.tid, loser.tid] },
			...(last ? { gids: [last.gid] } : {}),
			...(liveTill === undefined ? {} : { notBefore: liveTill }),
		},
	];
};

// --------------------------------------------------------------------- BOARDS

const upTo = (text: string, length: number) =>
	(text.length <= length ? text : `${text.slice(0, length - 1)}…`).padEnd(
		length,
	);

// (As wide as a phone has room for.)
const NAME_LENGTH = 15;

const standings = async (): Promise<Board> => {
	const season = g.get("season");
	const { now } = await currentPlaces({ liveShown: await getLiveShown() });
	const usePts = g.get("pointsFormula", season) !== "";
	const teamInfo = g.get("teamInfoCache");
	const rows = Map.groupBy(
		[...now].sort(([, a], [, b]) => a.rank - b.rank),
		([, { cid }]) => cid,
	);
	return {
		title: `${season} standings`,
		tables: [...rows].map(([cid, places]) => ({
			title:
				g.get("confs", season).find((conf) => conf.cid === cid)?.name ??
				"League",
			rows: places
				.map(([tid, { rank, record, gb }]) =>
					[
						String(rank).padStart(2),
						upTo(teamInfo[tid]?.name ?? "", NAME_LENGTH),
						record.padStart(6),
						...(usePts ? [] : [(gb === 0 ? "-" : String(gb)).padStart(4)]),
					].join(" "),
				)
				.join("\n"),
		})),
	};
};

const playoffs = async (): Promise<Board | undefined> => {
	const season = g.get("season");
	if (g.get("phase") < PHASE.PLAYOFFS) {
		return;
	}
	const stored = await idb.cache.playoffSeries.get(season);
	const liveShown = await getLiveShown();
	const row = stored && liveShown ? liveShown.playoffSeries(stored) : stored;
	if (!row) {
		return;
	}
	const byConf = await getPlayoffsByConf(season);
	const numRounds = g.get("numGamesPlayoffSeries", "current").length;
	const teamInfo = g.get("teamInfoCache");
	const name = (tid: number) =>
		upTo(teamInfo[tid]?.name ?? "", NAME_LENGTH).trimEnd();
	return {
		title: `${season} playoffs`,
		// (The round being played first.)
		tables: row.series
			.slice(0, Math.max(0, row.currentRound) + 1)
			.map((series, i) => ({
				title: helpers.upperCaseFirstLetter(
					helpers.playoffRoundName(i, numRounds, byConf),
				),
				rows: series
					.map(({ home, away }) => {
						if (!away) {
							return `${name(home.tid)} (bye)`;
						}
						// (Until the play-in is over, whoever is in that spot isn't
						// in it yet.)
						if (away.pendingPlayIn) {
							return `${name(home.tid)} 0-0 TBD`;
						}
						const [a, b] = home.won >= away.won ? [home, away] : [away, home];
						return `${name(a.tid)} ${a.won}-${b.won} ${name(b.tid)}`;
					})
					.join("\n"),
			}))
			.reverse(),
	};
};

export const leagueBoards = async (): Promise<
	Record<string, Board | undefined>
> => ({
	[STANDINGS]: await standings(),
	[PLAYOFFS]: await playoffs(),
});
