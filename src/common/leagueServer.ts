// A LEAGUE RUN BY A SERVER OF ITS OWN (server/), and its COMMISSIONERS.
//
// The server is in charge of simming, always. A commissioner's device - any
// that came in with the commissioner's invite - shows everything the device in
// charge of simming would, and what is pressed there the server does: the call
// goes to it as an order (leagues/{code}/orders), with the key from that
// invite, and it writes the answer on the same document.

import type { ScheduleRule } from "./scheduleTime.ts";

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
};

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
			}
		: undefined;

// The server of whoever starts a league, and the key it takes one on for.
export type OwnServer = { url: string; key: string };
export const isOwnServer = (value: any): value is OwnServer =>
	typeof value?.url === "string" && typeof value.key === "string";

// The league's id on the server, in the links it writes.
export const SERVER_LID = 1;

// An order nobody has played in this long is off: a sim asked for is wanted
// now, not whenever the server is back.
export const ORDER_GOOD_FOR_MS = 2 * 60_000;

export type ServerOrder = {
	tid: number;
	name: string;
	param: unknown;
	// A commissioner's.
	key?: string;
};

// Something the device in charge of simming could do, by its worker call.
export type CommissionerCall = {
	type: string;
	name: string;
	param: unknown;
	// The team and the school of whoever asks: some calls go by them.
	tid: number;
	sid?: number;
	// Past the next sim stop, whoever hasn't readied up.
	crossing?: boolean;
};

// Auto play, as its page sets it.
export type CommissionerAutoPlay = {
	enabled: boolean;
	rules: ScheduleRule[];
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
	  }
	| { ok: false; why: string };

export type Said = { text: string; type: string; persistent?: boolean };
