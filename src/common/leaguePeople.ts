// WHO IS WHO in a league with a server of its own (leagueServer.ts). Somebody
// with a part in it has a team, as its GM or an assistant, or a level, which is
// what they may do for the league, or both. Everybody else who has its link is
// a viewer: they see all of it, and do nothing.
//
// The server decides (server/people.ts); the Multiplayer page goes by the same
// to offer nobody what it wouldn't do.

import type { OwnAttributes } from "./leagueServer.ts";
import type { OnlineGms } from "./onlineLeague.ts";

// Lowest first.
export const LEVELS = ["mod", "coCommissioner", "commissioner"] as const;
export type Level = (typeof LEVELS)[number];
export const LEVEL_NAMES: Record<Level, string> = {
	commissioner: "Commissioner",
	coCommissioner: "Co-commissioner",
	mod: "Mod",
};

const rank = (level: Level | undefined) =>
	level === undefined ? 0 : LEVELS.indexOf(level) + 1;
export const isAtLeast = (level: Level | undefined, least: Level) =>
	rank(level) >= rank(least);

// `assistant`: sees what the team's GM does, and does nothing.
export type TeamPart = { tid: number; assistant?: true };
export type Part = { level?: Level; team?: TeamPart };

// This device's person, as the device keeps it. (No `id`: a viewer. `said`:
// what the server has heard about them from here.)
export type PartHere = Part & { id?: string; said?: string };

export type OnlinePerson = Part & {
	id: string;
	name: string;
	// Their devices, as the room knows them.
	uids: string[];
	own?: OwnAttributes;
	// A GM the league doesn't wait for (server/steps.ts).
	away?: true;
};

// A password nobody has used yet: for a part, or for another device of the
// person's own. (Not the password itself: that's between who makes it and who
// uses it.)
export type OnlinePassword = Part & {
	id: string;
	by: string;
	till: number;
	person?: string;
};

export type OnlinePeople = {
	// (Its GMs by team, as leagues without a server have them.)
	teams: OnlineGms;
	people: OnlinePerson[];
	passwords: OnlinePassword[];
	// Every device of theirs: what the room's rules go by.
	uids: string[];
};

export const gmOf = <T extends Part>(people: readonly T[], tid: number) =>
	people.find(({ team }) => team?.tid === tid && !team.assistant);
export const isGm = ({ team }: Part) => team !== undefined && !team.assistant;

// What there is to ask of the server about them, besides who this device's is.
export type PeopleAsk =
	| "password"
	| "give"
	| "makePassword"
	| "dropPassword"
	| "signOut"
	| "away"
	| "alerts"
	| "phone";

type Someone = Part & { id: string };

// Everybody may change the people below them. (Undefined: a viewer.)
export const isBelow = (who: Part | undefined, by: Part | undefined) =>
	rank(who?.level) < rank(by?.level);

// What there is to give for somebody at a level: those below it, and for the
// commissioner their own, which is then no longer theirs.
export const levelsToGive = (by: Part | undefined): Level[] =>
	LEVELS.filter(
		(level) =>
			rank(level) < rank(by?.level) ||
			(level === "commissioner" && by?.level === "commissioner"),
	);

// Whether somebody may put a person on a team (or, being one, themselves), or
// take them off it.
export const mayChangeTeam = (
	by: Someone | undefined,
	who: Someone | undefined,
	to: TeamPart | undefined,
	// That team's GM now, if it has one.
	there?: Someone,
) => {
	const isSelf = by !== undefined && by.id === who?.id;
	if (isSelf && !to) {
		return true;
	}
	return (
		isAtLeast(by?.level, "mod") &&
		(isSelf || isBelow(who, by)) &&
		(!to ||
			to.assistant === true ||
			there === undefined ||
			there.id === who?.id ||
			// (Their own, for somebody else.)
			there.id === by?.id ||
			isBelow(there, by))
	);
};

export const mayChangeLevel = (
	by: Someone | undefined,
	who: Someone | undefined,
	to: Level | undefined,
) => {
	if (by !== undefined && by.id === who?.id) {
		// (Stepping down. There is always a commissioner: that takes giving it to
		// somebody.)
		return by.level !== "commissioner" && rank(to) < rank(by.level);
	}
	return (
		isAtLeast(by?.level, "mod") &&
		isBelow(who, by) &&
		(to === undefined || levelsToGive(by).includes(to))
	);
};

// An ID and a password: nothing in them that looks like something else.
export const LETTERS = "23456789ABCDEFGHJKMNPQRSTUVWXYZ";
const ID_LENGTH = 5;
const PASSWORD_LENGTH = 8;

// What tells a person apart whatever they call themselves: made of the uid
// Google gives a device, so that nobody has a say in theirs. Everybody may
// know it.
export const deviceIdFrom = (hash: Uint8Array) => {
	let n = new DataView(hash.buffer, hash.byteOffset).getUint32(0);
	let id = "";
	for (let i = 0; i < ID_LENGTH; i++) {
		id += LETTERS[n % LETTERS.length];
		n = Math.floor(n / LETTERS.length);
	}
	return id;
};

const typed = (text: string) => text.toUpperCase().replace(/[^\dA-Z]/g, "");
export const readDeviceId = (text: string) => {
	const id = typed(text);
	return id.length === ID_LENGTH ? id : undefined;
};
export const readPassword = (text: string) => {
	const password = typed(text);
	return password.length === PASSWORD_LENGTH ? password : undefined;
};
// "K7MQ-2XPA"
export const newPassword = () => {
	let password = "";
	while (password.length < PASSWORD_LENGTH) {
		const [byte] = crypto.getRandomValues(new Uint8Array(1));
		// (All as likely as each other.)
		if (byte! < 256 - (256 % LETTERS.length)) {
			password += LETTERS[byte! % LETTERS.length];
		}
	}
	return `${password.slice(0, 4)}-${password.slice(4)}`;
};
