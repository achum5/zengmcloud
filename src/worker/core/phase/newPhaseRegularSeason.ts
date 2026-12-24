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
import type { Conditions, PhaseReturn } from "../../../common/types.ts";
import {
	EMAIL_ADDRESS,
	FACEBOOK_USERNAME,
	GAME_NAME,
	SUBREDDIT_NAME,
	TWITTER_HANDLE,
} from "../../../common/constants.ts";
import { getMetaAttribute, putMetaAttribute } from "../../db/metaAttributes.ts";
import { savePreseasonOdds } from "../sportsbook/savePreseasonOdds.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { calendarOn } from "../season/newCalendarSchedule.ts";
import { marqueeDraw } from "../season/marqueeDraw.ts";
import { saveRivals } from "../season/rivalries.ts";
import { gameFixesRoster } from "../sync/absentGms.ts";
import { settleBeforeGames } from "../sync/faBoard.ts";
import { pruneOldGames } from "./pruneOldGames.ts";

// Old box scores and replays, by Save Old Box Scores and Auto-Save Replays
// (pruneOldGames.ts; college games when the college season starts).
const deleteOldBoxScores = async () => {
	await pruneOldGames("pro");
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

	// An online league's free agents, for whoever ranked them in the preseason.
	await settleBeforeGames();

	// With the smart CPU, CPU teams cut to the roster limit now, while it is
	// still the preseason and a player drafted last summer can be let go for
	// nothing - on the first game day it was too late, and 39 draft picks
	// were cut owing their whole deals (the owner's league).
	if (smartVanillaOn()) {
		await team.checkRosterSizes("other");
	}
	// (And a GM's that is over, where it won't be waited for:
	// sync/absentGms.ts.)
	if (g.get("userTids").some(gameFixesRoster)) {
		await team.checkRosterSizes("user");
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

	const notifyPersistentStorage =
		!local.autoPlayUntil &&
		g.get("season") > g.get("startingSeason") &&
		Math.random() < 0.1;

	// Not awaited, because nothing depends on it, and if the tab closed before responding, the error would abort this phase change after its work is done but before finalize sets the phase
	toUIWithoutWaiting(
		"requestPersistentStorage",
		[{ notify: notifyPersistentStorage }],
		conditions,
	);

	if (!local.autoPlayUntil) {
		if (!notifyPersistentStorage) {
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
