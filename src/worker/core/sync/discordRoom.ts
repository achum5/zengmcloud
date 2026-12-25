import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { syncDebugLog } from "./debugLog.ts";
import { alertsOf } from "./gmAlerts.ts";
import {
	createDiscordPoster,
	type DiscordHook,
	type DiscordRoom,
} from "./discord.ts";
import { isTurnPast } from "./newsNotices.ts";
import { leagueBoards } from "./leaguePosts.ts";
import type { Room } from "./roomDoor.ts";

// The open league's Discord, as its room has it (kept up to date by
// roomKeeper.ts), and what posts there.

type Current = {
	lid: number;
	room: Room;
	discord: DiscordRoom;
};

let current: Current | undefined;

const here = () => (current?.lid === g.get("lid") ? current : undefined);

export const setDiscordRoom = (room: Current | undefined) => {
	current = room;
};

// (Known here as soon as it's done, not once the room has said it back.)
const setThread = (at: Current, place: string, id: string | undefined) => {
	const threads = { ...at.discord.threads };
	delete threads[place];
	if (id !== undefined) {
		threads[place] = id;
	}
	at.discord = { ...at.discord, threads };
};

// Whether there's anybody to tell of teams nobody in the league runs.
export const hasDiscord = () => {
	const discord = here()?.discord;
	return discord?.forum !== undefined || discord?.channel !== undefined;
};

const poster = createDiscordPoster({
	league: () => g.get("lid"),
	room: () => here()?.discord,
	teams: async () =>
		new Map(
			(await idb.cache.teams.getAll()).map((t) => [
				t.tid,
				{ ...t, discordId: alertsOf(t.tid).discordId },
			]),
		),
	boards: leagueBoards,
	isPast: isTurnPast,
	claimThread: async (place) => {
		const at = here();
		const claim = (await at?.room.claimDiscordThread(place)) ?? "busy";
		if (at && typeof claim === "object") {
			setThread(at, place, claim.id);
		}
		return claim;
	},
	putThread: async (place, id) => {
		const at = here();
		if (at) {
			setThread(at, place, id);
			await at.room.putDiscordThread(place, id);
		}
	},
	dropThread: async (place) => {
		const at = here();
		if (at) {
			setThread(at, place, undefined);
			await at.room.putDiscordThread(place, undefined);
		}
	},
	lost: (hook: DiscordHook) => {
		void here()
			?.room.loseDiscord(hook)
			.catch(() => {});
	},
	failed: (error) => {
		syncDebugLog("discord:failed", { error: String(error) });
	},
});

export const beginDiscordPost = poster.begin;
export const openDiscordForum = poster.openForum;
