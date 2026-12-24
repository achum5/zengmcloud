// A LEAGUE RUN BY A SERVER OF ITS OWN (server/), its GMs and COMMISSIONERS.
//
// The server is in charge of simming, always, and nobody else writes the
// league. What somebody does goes to it as an order (leagues/{code}/orders),
// with their device's key: it does what they may do (leaguePeople.ts says who
// is who, worker/core/sync/serverCalls.ts who may do what), and writes the
// answer on the same document.
//
// A commissioner's device shows everything the device in charge of simming
// would.

import type { OnlineAbout, OnlineRewind } from "./onlineLeague.ts";
import type { ScheduleRule } from "./scheduleTime.ts";
import type { StepLimits, TradeTeams } from "./types.ts";

// Who holds the authority document in a league with a server. (No device can
// write that: the room's rules only take a device's own id there.)
export const SERVER_ID = "server";
export const SERVER_NAME = "The league's server";

// What the server says about itself, beside who is in charge of simming.
export type LeagueServer = {
	// Where it is woken.
	url: string;
	// The status of a long sim it is part way through.
	simming?: string;
	// Why the last one ended early.
	stopped?: Said & { at: number };
	// What it has next waits for something a GM does (a roster put right, a
	// ready-up): a device that changes something wakes it.
	waiting?: boolean;
	// Shut till then, so that it can't cost its owner more than it may
	// (server/keeper.ts).
	resting?: number;
	// The last time a commissioner took the league back to one of its saves.
	rewound?: Pick<OnlineRewind, "at" | "by" | "to">;
	// What a phone subscribes to its notifications with (server/push.ts).
	pushKey?: string;
	// The Discord its news goes to, but for the part of its link that is secret.
	discord?: { url: string; lost?: boolean };
};

// Where a device's notifications go, as its browser gives it.
export type PhonePush = { endpoint: string; p256dh: string; auth: string };

// (A device sends who it is to that address: anybody else's word for it is
// not taken.)
export const serverIn = (
	holderId: string,
	value: any,
): LeagueServer | undefined =>
	holderId === SERVER_ID && typeof value?.url === "string"
		? {
				url: value.url,
				simming: value.simming ?? undefined,
				stopped: value.stopped ?? undefined,
				waiting: value.waiting === true,
				resting: value.resting ?? undefined,
				rewound: value.rewound ?? undefined,
				pushKey: value.pushKey ?? undefined,
				discord: value.discord ?? undefined,
			}
		: undefined;

// The server of whoever starts a league, and the key it takes one on for.
export type OwnServer = { url: string; key: string };
export const isOwnServer = (value: any): value is OwnServer =>
	typeof value?.url === "string" && typeof value.key === "string";

// What a server tells its owner (POST /leagues): the leagues on it, and what this
// month comes to so far, in dollars. `freeUsed`: how much of what Google gives
// for free, 1 being all of it. (None: nothing of it is free there.)
export type LeagueOnServer = {
	code: string;
	about?: Pick<OnlineAbout, "name" | "season" | "phase">;
	gms: string[];
	// When it last changed.
	at?: number;
	// It plays on by itself.
	autoPlay: boolean;
};
export type BillPart = { cost: number; freeUsed?: number };
export type ServerBill = {
	// The server stops before a month costs this much.
	limit: number;
	server: BillPart;
	database: BillPart;
	files: BillPart;
};
export type OwnersServer = {
	leagues: LeagueOnServer[];
	// Undefined: it can't see what it costs.
	bill?: ServerBill;
};

// The league's id on the server, in the links it writes.
export const SERVER_LID = 1;

// An order nobody has played in this long is off: a sim asked for is wanted
// now, not whenever the server is back.
export const ORDER_GOOD_FOR_MS = 2 * 60_000;

export type ServerOrder = {
	tid: number;
	// "call" (ServerCall), "autoPlay", "rewind" (server/saves.ts), or what is
	// asked about who is who (server/people.ts).
	name: string;
	param: unknown;
	// The device's own, and its uid, which the room checks.
	key?: string;
	uid?: string;
};
// Where one went, and what is in it: the next one from the league's door is
// written over the last.
export type SentOrder = { place: string; param: string };

// The school a GM coaches or follows, and those they have coached: kept on
// their device, and gone by in what they do.
export type OwnAttributes = {
	userSid?: number;
	followSid?: number;
	userSidHistory?: unknown;
};

// Something done on a device, by its worker call.
export type ServerCall = {
	type: string;
	name: string;
	param: unknown;
	// The team it's for, which a GM's device says no more than the server knows.
	tid: number;
	own?: OwnAttributes;
	// Past the next sim stop, whoever hasn't readied up.
	crossing?: boolean;
	// The trade put together on the device.
	trade?: TradeTeams;
	// The device's Global Settings that the call goes by (settingsOf).
	settings?: Record<string, unknown>;
};

// What the versions a rewind comes as are called.
export const REWIND_ACTION = "server.rewind";

// Its time limits till somebody sets them (server/steps.ts).
export const FIRST_LIMITS: StepLimits = { step: 24, faDay: 4, pick: 120 };

// Auto play, as its page sets it.
export type CommissionerAutoPlay = {
	enabled: boolean;
	rules: ScheduleRule[];
	limits?: StepLimits;
	// Whose clock the rules' times and days are on (an IANA name).
	timeZone: string;
};

export type OrderAnswer =
	| {
			ok: true;
			// What it changed is in the league as of this version.
			version?: number;
			// What the call gave back (serialize.ts, compressed).
			value?: string;
			// What it had to say, and the page it leads to.
			said?: Said[];
			goTo?: string;
			// What the device keeps from here on (packed too).
			own?: string;
	  }
	// `threw`: the call itself did, saying this. `lost`: it's not the server
	// that says so, which never answered.
	| { ok: false; why: string; threw?: true; lost?: true };

export type Said = { text: string; type: string; persistent?: boolean };

// What the server's own undo entries are numbered from, so that a device can
// tell them from its own.
export const SERVER_UNDO_FROM = 1_000_000_000;
