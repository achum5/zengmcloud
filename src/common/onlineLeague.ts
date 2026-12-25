// What an online league says about itself to somebody who has only its link,
// and to its own Multiplayer page.

import type { GmAlerts } from "./gmAlerts.ts";
import type { OnlinePeople } from "./leaguePeople.ts";
import type { OwnAttributes } from "./leagueServer.ts";

export type OnlineTeam = {
	tid: number;
	region: string;
	name: string;
	abbrev: string;
	imgURL?: string;
};

export type OnlineAbout = {
	name: string;
	season: number;
	phase: number;
	teams: OnlineTeam[];
};

// Who runs a team. A team let go of has an entry with nobody in it, which is
// how the device that had it knows.
export type OnlineGm = {
	name: string;
	uid?: string;
	// In a league with a server: the school they coach.
	own?: OwnAttributes;
	// (None: they never set any.)
	alerts?: GmAlerts;
};
export type OnlineGms = Record<number, OnlineGm>;

// The league's copy (worker/core/sync/leagueCopy.ts): `version` is the one it
// was made at, and `since` the oldest change still kept beside it - a league
// further back than that can only be downloaded again.
export type OnlineCopy = {
	generation: string;
	pieces: number;
	bytes: number;
	version: number;
	since: number;
	format: number;
	database: number;
	at: number;
};

// The league as its link shows it.
export type LeagueAtDoor = {
	about?: OnlineAbout;
	gms: OnlineGms;
	copy?: OnlineCopy;
	version: number;
	uid: string;
	hasServer: boolean;
};

// The league as its server has saved it (server/saves.ts), and the times it was
// taken back to one of those. `kept`: for good; the others go after a month.
export type OnlineSave = {
	id: string;
	at: number;
	text: string;
	kept?: true;
};
export type OnlineRewind = {
	at: number;
	by: string;
	// The save it went back to, as it was called.
	to: Pick<OnlineSave, "at" | "text">;
	// The one of the moment before.
	undo: string;
};
export type OnlineSaves = { saves: OnlineSave[]; rewinds: OnlineRewind[] };

// One a device keeps itself (worker/core/sync/deviceSaves.ts), of the league
// it has as `lid`, with its GM's team then. `season`: it's of that season's end.
export type DeviceSave = {
	id: string;
	lid: number;
	at: number;
	text: string;
	season?: number;
	name: string;
	userTid: number;
};

// "Dec 24, 5:00 AM (2027 regular season, day 12)"
export const saveName = ({ at, text }: Pick<OnlineSave, "at" | "text">) => {
	const date = new Date(at);
	const thisYear = date.getFullYear() === new Date().getFullYear();
	return `${date.toLocaleString("en-US", {
		year: thisYear ? undefined : "numeric",
		month: "short",
		day: "numeric",
		hour: "numeric",
		minute: "2-digit",
	})} (${text})`;
};

// Where the league's news goes in Discord (worker/core/sync/discord.ts).
export type OnlineDiscord = {
	// Its webhook, without the part that lets anybody post.
	url: string | undefined;
	// Discord stopped knowing the link it was given.
	lost: boolean;
};

// The league as its own Multiplayer page has it (roomKeeper.ts).
export type MpRoom = {
	code: string;
	uid: string;
	gms: OnlineGms;
	at: number;
	// When each team's GM was last in the game, as of `at`.
	seen: Record<number, number>;
	copy: OnlineCopy | undefined;
	// How much of a copy being put online is there (0-1).
	copying: number | undefined;
	// The league went on without this device for longer than its changes are
	// kept.
	tooFarBehind: boolean;
	// Undefined: not read yet.
	discord: OnlineDiscord | undefined;
	// Whether its news goes to one, which everybody may know.
	hasDiscord: boolean;
	// In a league with a server: its saves, who is who in it and when each of
	// them was last in the game, who has been watching, and the ID of this
	// device.
	saves: OnlineSaves | undefined;
	people: OnlinePeople | undefined;
	peopleSeen: Record<string, number>;
	viewers: OnlineViewers | undefined;
	deviceId: string | undefined;
	// What a phone subscribes to its notifications with.
	pushKey: string | undefined;
};

// Whoever has the league open without a part in it, the last day. (The names
// are of the latest few.)
export type OnlineViewers = { count: number; names: string[] };
export const VIEWER_DAY_MS = 24 * 60 * 60_000;

// Still in the game, as far as the others can tell (see roomKeeper.ts, which
// says so this often).
export const SEEN_EVERY_MS = 5 * 60_000;
export const isInTheGame = (seen: number | undefined, now: number) =>
	seen !== undefined && now - seen < 2.5 * SEEN_EVERY_MS;
