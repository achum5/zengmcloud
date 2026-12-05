import { startCollegeSeason } from "../collegeLevel/index.ts";
import { season, team } from "../index.ts";
import { saveClassicDays } from "../game/saveClassicDays.ts";
import { refreshCalendarDaysForNewSeason } from "../game/refreshCalendarDays.ts";
import { tradableOnForNewSeason } from "../game/tradableOn.ts";
import { collegePreseasonPoll } from "../college/polls.ts";
import { collegeMigrate } from "../college/setup.ts";
import { idb } from "../../db/index.ts";
import {
	g,
	helpers,
	local,
	logEvent,
	toUIWithoutWaiting,
} from "../../util/index.ts";
import type { Conditions, Game, PhaseReturn } from "../../../common/types.ts";
import {
	EMAIL_ADDRESS,
	FACEBOOK_USERNAME,
	GAME_NAME,
	SUBREDDIT_NAME,
	TWITTER_HANDLE,
} from "../../../common/constants.ts";
import { getMetaAttribute, putMetaAttribute } from "../../db/metaAttributes.ts";
import { savePreseasonOdds } from "../sportsbook/savePreseasonOdds.ts";
import { isAllStarGame } from "../../../common/specialGames.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { calendarOn } from "../season/newCalendarSchedule.ts";
import { marqueeDraw } from "../season/marqueeDraw.ts";
import { saveRivals } from "../season/rivalries.ts";
import { proGamesBySeason } from "../../db/merged/games.ts";

class GameHasYourTeamCache {
	cache: Record<number, boolean> = {};
	userTidCache: Record<number, number> = {};

	getUserTid(season: number) {
		let userTid = this.userTidCache[season];
		if (userTid === undefined) {
			userTid = g.get("userTid", season);
			this.userTidCache[season] = userTid;
		}

		return userTid;
	}

	check(game: Game) {
		const cached = this.cache[game.gid];
		if (cached !== undefined) {
			return cached;
		}

		const userTid = this.getUserTid(game.season);

		const value =
			game.teams[0].tid === userTid || game.teams[1].tid === userTid;
		this.cache[game.gid] = value;

		return value;
	}
}

const deleteOldBoxScores = async () => {
	const saveOldBoxScores = g.get("saveOldBoxScores");
	if (
		saveOldBoxScores.pastSeasons === "all" &&
		saveOldBoxScores.pastSeasonsType === "all"
	) {
		// Not deleting anything
	} else {
		// Extra flush before reading games from IndexedDB, in case there is a game in memory with an added/deleted note
		await idb.cache.flush(["games"]);

		// readwrite index is slow here in Firefox unless we iterate using openKeyCursor, but that means it's difficult to apply complex logic to deciding when to delete a game. So iterate with full objects in a readonly cursor, and save the deleting for later (happens at the end of phase change, so very soon) because just deleting a bunch of games by their primary key is fast (well, kind of... if you have like 100k games or something it's fairly slow, but that shouldn't happen unless the user does something weird).
		const gameIndex = idb.league.transaction("games").store.index("season");

		let range;
		if (
			saveOldBoxScores.pastSeasonsType === "all" &&
			saveOldBoxScores.pastSeasons !== "all" &&
			saveOldBoxScores.pastSeasons > 0
		) {
			// If we're saving all box scores in the past N seasons, we can use an IDBKeyRange to avoid event looking at those box scores
			range = IDBKeyRange.upperBound(
				g.get("season") - saveOldBoxScores.pastSeasons,
				true,
			);
		}

		// For performance, not sure how much it actually matters
		const gameHasYourTeamCache = new GameHasYourTeamCache();

		// Gids deleted this pass, so saved replays for them can be pruned too.
		const deletedGids = new Set<number>();

		const saveIfMeetsConditions = (
			type: Exclude<keyof typeof saveOldBoxScores, "pastSeasons">,
			game: Game,
		) => {
			return (
				saveOldBoxScores[type] === "all" ||
				(saveOldBoxScores[type] === "your" && gameHasYourTeamCache.check(game))
			);
		};

		// (Pro games: college ones are kept for College Box Scores' seasons -
		// collegeLevel/season.ts.)
		for await (const { value: game } of proGamesBySeason(gameIndex, range)) {
			if (saveIfMeetsConditions("pastSeasonsType", game)) {
				if (
					saveOldBoxScores.pastSeasons === "all" ||
					game.season >= g.get("season") - saveOldBoxScores.pastSeasons
				) {
					continue;
				}
			}
			if (saveIfMeetsConditions("note", game)) {
				if (game.noteBool) {
					continue;
				}
			}
			if (saveIfMeetsConditions("playoffs", game)) {
				if (game.playoffs) {
					continue;
				}
			}
			if (saveIfMeetsConditions("finals", game)) {
				if (game.finals) {
					continue;
				}
			}
			if (saveIfMeetsConditions("playerFeat", game)) {
				const userTid = gameHasYourTeamCache.getUserTid(game.season);
				if (
					game.teams.some(
						(t) =>
							t.playerFeat &&
							(saveOldBoxScores.playerFeat === "all" || t.tid === userTid),
					)
				) {
					continue;
				}
			}
			if (saveIfMeetsConditions("clutchPlays", game)) {
				if (game.clutchPlays && game.clutchPlays.length > 0) {
					continue;
				}
			}
			if (saveIfMeetsConditions("allStar", game)) {
				if (isAllStarGame(game.teams[0].tid, game.teams[1].tid)) {
					continue;
				}
			}

			// If we made it this far, game is not to be saved
			await idb.cache.games.delete(game.gid);
			deletedGids.add(game.gid);
		}

		// Prune any saved live-sim replays whose box score was just deleted - a
		// replay is only useful while its game exists. Iterate the (small) set of
		// saved-replay gids and delete only those being removed, so we don't emit
		// spurious deletes for the many games that never had a replay.
		if (deletedGids.size > 0) {
			const replayGids = await idb.league.getAllKeys("liveGamePlayByPlay");
			for (const gid of replayGids) {
				if (deletedGids.has(gid as number)) {
					await idb.cache.liveGamePlayByPlay.delete(gid as number);
				}
			}
		}
	}
};

const newPhaseRegularSeason = async (
	conditions: Conditions,
): Promise<PhaseReturn> => {
	const teams = await team.getFormattedAll({
		attrs: ["tid", "homeCity"],
		seasonAttrs: ["cid", "did", "abbrev", "region"],
		season: g.get("season"),
		active: true,
	});

	// With the smart CPU, CPU teams cut to the roster limit now, while it is
	// still the preseason and a player drafted last summer can be let go for
	// nothing - on the first game day it was too late, and 39 draft picks
	// were cut owing their whole deals (the owner's league).
	if (smartVanillaOn()) {
		await team.checkRosterSizes("other");
	}

	// Opening night, Christmas and Rivals Week get the matchups the league
	// wants to see.
	let marquee;
	if (calendarOn()) {
		try {
			marquee = await marqueeDraw(g.get("season"));
		} catch (error) {
			console.error("Could not rate the teams' draw", error);
		}
	}
	// (A sim day is a night with games: a date with none is skipped, its
	// days counted at the next night - calendarTicks.ts.)
	const { tids, dates, classicDays, rivals } = season.newCalendarSchedule(
		teams,
		undefined,
		marquee,
	);
	await season.setSchedule(tids, dates);
	if (classicDays !== undefined) {
		await saveClassicDays(classicDays);
	}
	// Rivals Week's rivalries, for its national games.
	await saveRivals(g.get("season"), rivals ?? []);
	// Trade waits to the NBA's dates, on this season's own (tradableOn.ts).
	await tradableOnForNewSeason(dates !== undefined);
	// Injuries and trade waits carried over: the days of this season they take.
	await refreshCalendarDaysForNewSeason(dates !== undefined);

	await deleteOldBoxScores();

	// Without this, then there is a race condition creating it on demand in addGame, and some of the first day's games are lost
	await idb.cache.headToHeads.put({
		season: g.get("season"),
		regularSeason: {},
		playoffs: {},
	});

	// The lines the season starts on, for the team pages. A garnish: a failure
	// here must never stop the season from starting.
	try {
		await savePreseasonOdds();
	} catch (error) {
		console.error("Could not save preseason odds", error);
	}

	if (!local.autoPlayUntil) {
		if (g.get("season") > g.get("startingSeason") && Math.random() < 0.1) {
			// Not awaited, because nothing depends on it, and if the tab closed before responding, the error would abort this phase change after its work is done but before finalize sets the phase
			toUIWithoutWaiting("requestPersistentStorage", [], conditions);
		} else {
			const naggedMailingList =
				(await getMetaAttribute("naggedMailingList")) ?? 0;
			if (
				!local.mailingList &&
				g.get("season") === g.get("startingSeason") + 3 &&
				g.get("lid") > 3 &&
				(naggedMailingList === 0 ||
					(naggedMailingList === 1 && Math.random() < 0.01))
			) {
				await putMetaAttribute("naggedMailingList", naggedMailingList + 1);
				logEvent({
					extraClass: "",
					persistent: true,
					saveToDb: false,
					text: `<b>Mailing List</b><br>If you'd like to receive a quarterly email containing the latest news about ${GAME_NAME}, <a href="https://landing.mailerlite.com/webforms/landing/z7d2z9" target="_blank">subscribe to our newsletter here</a>.`,
					type: "info",
				});
			} else {
				const nagged = await getMetaAttribute("nagged");

				if (
					g.get("season") === g.get("startingSeason") + 3 &&
					g.get("lid") > 3 &&
					(nagged === 0 || nagged === undefined)
				) {
					await putMetaAttribute("nagged", 1);
					await idb.cache.messages.add({
						read: false,
						from: "The Commissioner",
						year: g.get("season"),
						text: `<p>Hi. Sorry to bother you, but I noticed that you've been playing this game a bit. Hopefully that means you like it. Either way, I would really appreciate some feedback to help me make it better. <a href="mailto:${EMAIL_ADDRESS}">Send an email</a> (${EMAIL_ADDRESS}) or join the discussion on <a href="http://www.reddit.com/r/${SUBREDDIT_NAME}/">Reddit</a> or <a href="https://zengm.com/discord/">Discord</a>.</p>`,
					});
				} else if (nagged !== undefined) {
					if (
						(nagged === 1 && Math.random() < 0.125) ||
						(nagged >= 2 && Math.random() < 0.0125)
					) {
						await putMetaAttribute("nagged", 2);
						await idb.cache.messages.add({
							read: false,
							from: "The Commissioner",
							year: g.get("season"),
							text: `<p>Hi. Sorry to bother you again, but if you like the game, please share it with your friends! Also:</p><p><a href="https://twitter.com/${TWITTER_HANDLE}">Follow ${GAME_NAME} on Twitter</a></p><p><a href="https://www.facebook.com/${FACEBOOK_USERNAME}">Like ${GAME_NAME} on Facebook</a></p><p><a href="http://www.reddit.com/r/${SUBREDDIT_NAME}/">Discuss ${GAME_NAME} on Reddit</a></p><p><a href="https://zengm.com/discord/">Chat with ${GAME_NAME} players and devs on Discord</a></p><p>The more people that play ${GAME_NAME}, the more motivation I have to continue improving it. So it is in your best interest to help me promote the game! If you have any other ideas, please <a href="mailto:${EMAIL_ADDRESS}">email me</a>.</p>`,
						});
					} else if (
						__SPORT === "basketball" &&
						nagged >= 2 &&
						nagged <= 3 &&
						Math.random() < 0.5
					) {
						// Skipping 3, obsolete
						await putMetaAttribute("nagged", 4);
						await idb.cache.messages.add({
							read: false,
							from: "The Commissioner",
							year: g.get("season"),
							text: '<p>Want to try multiplayer Basketball GM? Some intrepid souls have banded together to form online multiplayer leagues, and <a href="https://www.reddit.com/r/BasketballGM/wiki/basketball_gm_multiplayer_league_list">you can find a user-made list of them here</a>.</p>',
						});
					}
				}
			}
		}
	}

	if (g.get("college")) {
		await collegeMigrate();
		await collegePreseasonPoll();
	}

	// A pro league's college level starts its season alongside.
	await startCollegeSeason();

	let redirect;
	if (g.get("season") > g.get("startingSeason")) {
		redirect = {
			url: helpers.leagueUrl(["season_preview"]),
			text: "View season preview",
		};
	}

	return {
		redirect,
		updateEvents: ["playerMovement"],
	};
};

export default newPhaseRegularSeason;
