// What an online league says about itself to somebody who has only its link,
// and to its own Multiplayer page.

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
export type OnlineGm = { name: string; uid?: string };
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
};

// The league's news in Discord (worker/core/sync/discord.ts): in a forum, where
// people follow teams and players, and in a normal channel.
export type OnlineDiscord = {
	forum: boolean;
	channel: boolean;
	// Discord stopped knowing the link it was given.
	lost: boolean;
	// How many posts the forum has so far.
	posts: number;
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
};

// Still in the game, as far as the others can tell (see roomKeeper.ts, which
// says so this often).
export const SEEN_EVERY_MS = 5 * 60_000;
export const isInTheGame = (seen: number | undefined, now: number) =>
	seen !== undefined && now - seen < 2.5 * SEEN_EVERY_MS;
