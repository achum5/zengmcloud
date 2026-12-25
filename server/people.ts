// WHO IS WHO in the league (common/leaguePeople.ts), as the server keeps it:
// everybody with a team or a level, by the devices they are on. What they ask
// for comes with their device's key, and its uid, which the room has checked.
//
// Nobody gives themselves a part. Somebody above them does, by the ID the
// newcomer's own screen shows - whoever else goes by their name has another -
// or by a password for that part, which works once.
//
// The league goes back in a rewind and this doesn't: who has been put out
// since stays out, and a password used since stays used.

import { randomUUID } from "node:crypto";
import { readGmAlerts, type GmAlerts } from "../src/common/gmAlerts.ts";
import type { OwnAttributes, PhonePush } from "../src/common/leagueServer.ts";
import {
	gmOf,
	isAtLeast,
	isGm,
	LEVELS,
	mayChangeLevel,
	mayChangeTeam,
	newPassword,
	readDeviceId,
	readPassword,
	type Level,
	type OnlinePeople,
	type Part,
} from "../src/common/leaguePeople.ts";
import type { OnlineGms } from "../src/common/onlineLeague.ts";
import { league } from "../src/worker/core/index.ts";
import { gracePeriodEnd } from "../src/worker/core/team/switchTo.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import { hashOfKey, hashOfPassword, isOwner } from "./key.ts";
import { need, Refused } from "./moves.ts";
import { isPhonePush } from "./push.ts";
import { goesAway, isHere } from "./steps.ts";

type Device = {
	// (Of one that hasn't told its key yet, or hasn't been back since it had
	// another uid.)
	key?: string;
	uid?: string;
	// It takes notifications (push.ts).
	phone?: true;
};
export type Person = Part & {
	id: string;
	name: string;
	devices: Device[];
	// Their school, as they last had it.
	own?: OwnAttributes;
	// What they want to be told, once they have said.
	alerts?: GmAlerts;
	// Whoever the server belongs to.
	owner?: true;
	// When they last did something in the league, the steps it has gone on
	// without them since, and whether it still waits for them (steps.ts).
	acted?: number;
	missed?: string[];
	away?: "missed" | "said";
};

type Password = {
	id: string;
	hash: string;
	// Whose it is: it does what they may do when it's used.
	by: string;
	at: number;
	till: number;
	used?: true;
	part: Part;
	// Another device of theirs.
	person?: string;
};

export type People = {
	list: Person[];
	passwords: Password[];
	// Wrong ones, by whose device.
	wrong: { uid: string; times: number; at: number }[];
	// From before there were people: whoever has the key this is the hash of is
	// the commissioner.
	commissioner?: string;
};

const DAY_MS = 24 * 60 * 60_000;
const PASSWORD_GOOD_FOR_MS = 7 * DAY_MS;
const DEVICE_GOOD_FOR_MS = 60 * 60_000;
// (So that whoever comes with one that's been used is told so.)
const PASSWORDS_KEPT_MS = 30 * DAY_MS;
const MOST_PASSWORDS = 100;
const WRONG_AT_ONCE = 5;
const WRONG_FOR_MS = 10 * 60_000;
const MOST_WRONG_KEPT = 200;
const MOST_DEVICES = 10;
const MOST_PEOPLE = 300;
const LONGEST_NAME = 40;
const NOT_THEIRS = "You can't do that.";
const HASH = /^[\da-f]{64}$/;

export type Asks = { key?: string; uid?: string };

export const personOf = ({ list }: People, { key, uid }: Asks) => {
	const hash = key === undefined ? undefined : hashOfKey(key);
	return (
		list.find(({ devices }) =>
			devices.some((device) => hash !== undefined && device.key === hash),
		) ??
		list.find(({ devices }) =>
			devices.some((device) => uid !== undefined && device.uid === uid),
		)
	);
};

const byId = ({ list }: People, id: unknown) =>
	list.find((person) => person.id === id);

const isGood = ({ used, till }: Password) => !used && till > Date.now();

// As everybody in the room sees them.
export const shownPeople = (people: People): OnlinePeople => {
	const uidsOf = ({ devices }: Person) =>
		devices.flatMap(({ uid }) => uid ?? []);
	const teams: OnlineGms = {};
	for (const person of people.list) {
		if (isGm(person)) {
			teams[person.team!.tid] = {
				name: person.name,
				uid: uidsOf(person)[0],
				own: person.own,
				...(person.alerts ? { alerts: person.alerts } : {}),
			};
		}
	}
	return {
		teams,
		people: people.list.map((person) => ({
			id: person.id,
			name: person.name,
			level: person.level,
			team: person.team,
			own: person.own,
			uids: uidsOf(person),
			...(person.away && isGm(person) ? { away: true as const } : {}),
		})),
		passwords: people.passwords.filter(isGood).map((password) => ({
			id: password.id,
			by: byId(people, password.by)?.name ?? "",
			till: password.till,
			person: password.person,
			...password.part,
		})),
		uids: people.list.flatMap(uidsOf),
	};
};

// The devices each team's board is for, by its tid.
export const readersOf = ({ list }: People) => {
	const readers: Record<number, string[]> = {};
	for (const { devices, team } of list) {
		if (team) {
			readers[team.tid] = [
				...(readers[team.tid] ?? []),
				...devices.flatMap(({ uid }) => uid ?? []),
			];
		}
	}
	return readers;
};

const newPerson = (person: Omit<Person, "id">): Person => ({
	id: randomUUID().slice(0, 8),
	...person,
});

// Whoever puts a league online, on the server that is theirs.
export const firstPeople = (
	tid: number,
	name: string,
	devices: Device[],
): People => ({
	list: [
		newPerson({
			name: named(name) ?? "Commissioner",
			level: "commissioner",
			team: { tid },
			devices,
			owner: true,
		}),
	],
	passwords: [],
	wrong: [],
});

// (By a key that is hashed already.)
export const isCommissioners = ({ list, commissioner }: People, hash: string) =>
	commissioner === hash ||
	list.some(
		({ level, devices }) =>
			level === "commissioner" && devices.some(({ key }) => key === hash),
	);

// A league from before: whose team was whose, by the key of each, and the one
// key every commissioner had.
export const peopleBefore = (
	seats: Record<
		string,
		{ name: string; key?: string; uid?: string; own?: OwnAttributes }
	>,
	commissioner: string | undefined,
): People => {
	const list = Object.entries(seats).flatMap(
		([tid, { name, key, uid, own }]) =>
			name === ""
				? []
				: [
						newPerson({
							name,
							team: { tid: Number(tid) },
							devices: [{ key, uid }],
							own,
						}),
					],
	);
	return { list, passwords: [], wrong: [], commissioner };
};

const named = (name: unknown): string | undefined => {
	const plain =
		typeof name === "string"
			? name
					.replaceAll(/[\p{C}\p{Z}]+/gu, " ")
					.trim()
					.slice(0, LONGEST_NAME)
			: "";
	return plain === "" ? undefined : plain;
};

// (No two of them go by one name.)
const freeName = (people: People, name: unknown, self?: Person) => {
	const wanted = named(name);
	if (wanted === undefined) {
		throw new Refused("Enter your name first.");
	}
	const taken = new Set(
		people.list
			.filter(({ id }) => id !== self?.id)
			.map(({ name }) => name.toLowerCase()),
	);
	let free = wanted;
	for (let n = 2; taken.has(free.toLowerCase()); n++) {
		free = `${wanted} (${n})`;
	}
	return free;
};

const change = (people: People, id: string, to: Partial<Person>): People => ({
	...people,
	list: people.list.map((person) =>
		person.id === id ? { ...person, ...to } : person,
	),
});

// The commissioner's part, by what proves the league is theirs.
const makeOwner = (people: People, id: string): People => ({
	...people,
	list: people.list.map(({ owner, ...person }) =>
		person.id === id
			? { ...person, level: "commissioner", owner: true }
			: person.level === "commissioner"
				? { ...person, level: "coCommissioner" }
				: person,
	),
});

// (Whoever has no part any more is a viewer, whom nobody keeps.)
const withoutViewers = (people: People): People => {
	const list = people.list.filter(({ level, team }) => level || team);
	return {
		...people,
		list,
		passwords: people.passwords.filter(
			({ used, person }) =>
				used || !person || list.some(({ id }) => id === person),
		),
	};
};

// Somebody's part changed, by somebody who may. Whoever had what they get is
// without it.
const givePart = async (
	people: People,
	by: Person | undefined,
	who: Person,
	part: { level?: Level | null; team?: Part["team"] | null },
): Promise<People> => {
	const isKnown = byId(people, who.id) !== undefined;
	const known = isKnown ? who : undefined;
	let after: People = isKnown
		? people
		: { ...people, list: [...people.list, who] };
	need(after.list.length <= MOST_PEOPLE, "There are too many people already.");

	if (part.team !== undefined) {
		const team = part.team ?? undefined;
		if (team) {
			const { tid, assistant } = team;
			const t = Number.isInteger(tid)
				? await idb.cache.teams.get(tid)
				: undefined;
			need(t && !t.disabled && [undefined, true].includes(assistant));
		}
		const there =
			team && !team.assistant ? gmOf(people.list, team.tid) : undefined;
		if (!mayChangeTeam(by, known, team, there)) {
			throw new Refused(NOT_THEIRS);
		}
		if (there && there.id !== who.id) {
			after = change(after, there.id, { team: undefined });
		}
		after = change(after, who.id, {
			team: team && { tid: team.tid, ...(team.assistant ? team : {}) },
			away: undefined,
			missed: undefined,
		});
		if (team && !team.assistant) {
			// (Any password for it was for whoever came first.)
			after.passwords = after.passwords.filter(
				({ used, part }) => used || part.team?.tid !== team.tid || !isGm(part),
			);
		}
	}

	if (part.level !== undefined) {
		const level = part.level ?? undefined;
		need(level === undefined || LEVELS.includes(level));
		if (level !== known?.level) {
			if (!mayChangeLevel(by, known, level)) {
				throw new Refused(NOT_THEIRS);
			}
			after = change(after, who.id, { level });
			if (level === "commissioner") {
				after = change(after, by!.id, { level: "coCommissioner" });
			}
		}
	}
	return withoutViewers(after);
};

// The teams with a GM are the ones the computer keeps its hands off, and
// nobody is on a team there isn't.
export const teamsFor = async (people: People): Promise<People> => {
	const there = new Set<number>();
	for (const { team } of people.list) {
		const t = team && (await idb.cache.teams.get(team.tid));
		if (t && !t.disabled) {
			there.add(t.tid);
		}
	}
	if (people.list.every(({ team }) => !team || there.has(team.tid))) {
		return people;
	}
	return withoutViewers({
		...people,
		list: people.list.map((person) =>
			person.team && !there.has(person.team.tid)
				? { ...person, team: undefined }
				: person,
		),
	});
};
const userTidsOf = ({ list }: People) =>
	list
		.filter(isGm)
		.map(({ team }) => team!.tid)
		.sort((a, b) => a - b);
export const hasItsTeams = (people: People) =>
	JSON.stringify(userTidsOf(people)) === JSON.stringify(g.get("userTids"));
export const setTeams = async (people: People, before?: People) => {
	if (!hasItsTeams(people)) {
		const userTids = userTidsOf(people);
		const newcomer = userTids.some((tid) => !g.get("userTids").includes(tid));
		await league.setGameAttributes({
			userTids,
			// (The only GM, fired or wanted elsewhere.)
			...(newcomer && (g.get("gameOver") || g.get("otherTeamsWantToHire"))
				? {
						gameOver: false,
						otherTeamsWantToHire: false,
						gracePeriodEnd: gracePeriodEnd(),
					}
				: {}),
		});
	}
	// The school of somebody who doesn't run anything any more is the
	// computer's again too.
	const coaches = ({ list }: People) =>
		list
			.filter(
				(person) => isGm(person) || isAtLeast(person.level, "coCommissioner"),
			)
			.flatMap(({ own }) => own?.userSid ?? []);
	const left = before
		? coaches(before).filter((sid) => !coaches(people).includes(sid))
		: [];
	const sids = g.get("collegeUserSids");
	if (sids?.some((sid) => left.includes(sid))) {
		await league.setGameAttributes({
			collegeUserSids: sids.filter((sid) => !left.includes(sid)),
		});
	}
};

// --- What somebody asks for ------------------------------------------------

export type Desk = {
	people: People;
	ownerKey: string;
	// The devices in the room that show this ID.
	devicesCalled: (id: string) => Promise<{ uid: string; name: unknown }[]>;
	// Where a device's notifications go, for the server alone.
	putPhone: (uid: string, push: PhonePush | undefined) => Promise<void>;
};
type Answer = Promise<{ people: People; value?: unknown }>;

const withDevice = (person: Person, device: Device): Device[] =>
	[
		person.devices.some(({ uid, phone }) => phone && uid === device.uid)
			? { ...device, phone: true as const }
			: device,
		...person.devices.filter(
			({ key, uid }) =>
				(key === undefined || key !== device.key) &&
				(uid === undefined || uid !== device.uid),
		),
	].slice(0, MOST_DEVICES);

const deviceOf = ({ key, uid }: Asks): Device => {
	need(typeof uid === "string" && key !== undefined && HASH.test(key));
	return { key: hashOfKey(key!), uid };
};

// (Anybody else had its uid, or its key: a device is one person's.)
const settle = (people: People, id: string, device: Device): People => ({
	...people,
	list: people.list.map((person) =>
		person.id === id
			? { ...person, devices: withDevice(person, device) }
			: {
					...person,
					devices: person.devices.filter(
						({ key, uid }) => key !== device.key && uid !== device.uid,
					),
				},
	),
});

// A device of somebody's says who it is, and what they go by: Google gave it
// another uid, or it has only been told of by its ID.
const hello = async (
	{ people }: Desk,
	asks: Asks,
	param: { name?: unknown; commissioner?: unknown } | undefined,
): Answer => {
	const device = deviceOf(asks);
	let who = personOf(people, asks);
	let after = people;
	const { commissioner } = people;
	if (
		commissioner !== undefined &&
		(device.key === commissioner ||
			(typeof param?.commissioner === "string" &&
				hashOfKey(param.commissioner) === commissioner))
	) {
		after = { ...people };
		delete after.commissioner;
		if (!who) {
			who = newPerson({ name: freeName(people, param?.name), devices: [] });
			after.list = [...after.list, who];
		}
		after = makeOwner(after, who.id);
	}
	if (!who) {
		throw new Refused("You're a viewer in this league.");
	}
	after = settle(after, who.id, device);
	return {
		people: change(after, who.id, { name: freeName(after, param?.name, who) }),
	};
};

const wrongPassword = (people: People, uid: string): People => {
	const before = people.wrong.filter(
		({ at }) => at > Date.now() - WRONG_FOR_MS,
	);
	const times = before.find((wrong) => wrong.uid === uid)?.times ?? 0;
	return {
		...people,
		wrong: [
			{ uid, times: times + 1, at: Date.now() },
			...before.filter((wrong) => wrong.uid !== uid),
		].slice(0, MOST_WRONG_KEPT),
	};
};

// The server's own name, by whoever set it up, is the commissioner's part
// again: on a new phone, or taken back.
const takeBack = (
	people: People,
	who: Person | undefined,
	device: Device,
	name: unknown,
): People => {
	const there = who ?? people.list.find(({ owner }) => owner);
	const it = there ?? newPerson({ name: freeName(people, name), devices: [] });
	const after = there ? people : { ...people, list: [...people.list, it] };
	return settle(makeOwner(after, it.id), it.id, device);
};

// Refused, and written down.
class Wrong extends Refused {
	readonly people: People;

	constructor(why: string, people: People) {
		super(why);
		this.people = people;
	}
}

const password = async (
	{ people, ownerKey }: Desk,
	asks: Asks,
	param: { password?: unknown; name?: unknown } | undefined,
): Answer => {
	const device = deviceOf(asks);
	const wrong = people.wrong.find(({ uid }) => uid === device.uid);
	if (
		wrong &&
		wrong.times >= WRONG_AT_ONCE &&
		wrong.at > Date.now() - WRONG_FOR_MS
	) {
		throw new Refused("Too many wrong passwords. Try again in 10 minutes.");
	}
	const text = typeof param?.password === "string" ? param.password : "";
	const who = personOf(people, asks);
	const right = {
		...people,
		wrong: people.wrong.filter(({ uid }) => uid !== device.uid),
	};
	if (isOwner(text.trim().toLowerCase().split("-").at(-1), ownerKey)) {
		return { people: takeBack(right, who, device, param?.name) };
	}
	const plain = readPassword(text);
	const hash = plain && hashOfPassword(plain, ownerKey);
	const its = people.passwords.find((password) => password.hash === hash);
	if (!its) {
		throw new Wrong("Wrong password.", wrongPassword(people, device.uid!));
	}
	if (its.used) {
		throw new Refused("That password has been used already.");
	}
	if (!isGood(its)) {
		throw new Refused("That password is too old. Ask for a new one.");
	}
	const after = {
		...right,
		passwords: people.passwords.map((password) =>
			password.id === its.id ? { ...password, used: true as const } : password,
		),
	};
	if (its.person !== undefined) {
		if (who && who.id !== its.person) {
			throw new Refused("You're somebody else in this league already.");
		}
		return { people: settle(after, its.person, device) };
	}
	const by = byId(people, its.by);
	const it =
		who ??
		newPerson({ name: freeName(people, param?.name), devices: [device] });
	const { team, level } = its.part;
	try {
		return {
			people: settle(
				await givePart(after, by, it, {
					...(team ? { team } : {}),
					// (Never a step down.)
					...(level && !isAtLeast(it.level, level) ? { level } : {}),
				}),
				it.id,
				device,
			),
		};
	} catch (error) {
		if (error instanceof Refused) {
			throw new Refused("That password doesn't work any more.");
		}
		throw error;
	}
};

const mustBe = (by: Person | undefined): Person => {
	if (!by) {
		throw new Refused("You're a viewer in this league.");
	}
	return by;
};

// Somebody given a part, or without one from now on: by who they are, or a
// newcomer by their ID.
const give = async (
	{ people, devicesCalled }: Desk,
	asks: Asks,
	param: { to?: any; level?: any; team?: any } | undefined,
): Answer => {
	const by = mustBe(personOf(people, asks));
	let who = byId(people, param?.to?.person);
	if (!who && param?.to?.person !== undefined) {
		throw new Refused("They aren't in the league any more.");
	}
	if (!who) {
		if (!isAtLeast(by.level, "mod")) {
			throw new Refused(NOT_THEIRS);
		}
		const id =
			typeof param?.to?.id === "string" ? readDeviceId(param.to.id) : undefined;
		const found = id === undefined ? [] : await devicesCalled(id);
		if (found.length === 0) {
			throw new Refused(
				"Nobody in this league has that ID. They have to open the league link and join first.",
			);
		}
		if (found.length > 1) {
			throw new Refused("Two people have that ID. Create a password instead.");
		}
		const { uid, name } = found[0]!;
		who =
			personOf(people, { uid }) ??
			newPerson({
				name: freeName(people, named(name) ?? "Somebody"),
				devices: [{ uid }],
			});
	}
	return { people: await givePart(people, by, who, param ?? {}) };
};

const makePassword = async (
	{ people, ownerKey }: Desk,
	asks: Asks,
	param: { level?: any; team?: any; device?: unknown } | undefined,
): Answer => {
	const by = mustBe(personOf(people, asks));
	const kept = people.passwords.filter(
		({ at }) => at > Date.now() - PASSWORDS_KEPT_MS,
	);
	const isDevice = param?.device === true;
	const part: Part = {};
	if (!isDevice) {
		const { level, team } = param ?? {};
		need(level || team);
		if (level === "commissioner") {
			// (That one goes to somebody they can see.)
			throw new Refused(NOT_THEIRS);
		}
		// (Whoever it's for, a stranger as yet. It's asked again when it's used.)
		const nobody = newPerson({ name: "nobody", devices: [] });
		await givePart(people, by, nobody, {
			...(team ? { team } : {}),
			...(level ? { level } : {}),
		});
		if (level) {
			part.level = level;
		}
		if (team) {
			part.team = { tid: team.tid, ...(team.assistant ? team : {}) };
		}
	}
	const passwords = kept.filter(
		(password) =>
			password.used ||
			// (The last one for the same is off.)
			!(isDevice
				? password.person === by.id
				: isGm(part) &&
					isGm(password.part) &&
					password.part.team!.tid === part.team!.tid),
	);
	need(
		passwords.filter(isGood).length < MOST_PASSWORDS,
		"There are too many unused passwords already.",
	);
	const text = newPassword();
	const id = randomUUID().slice(0, 8);
	const at = Date.now();
	return {
		people: {
			...people,
			passwords: [
				...passwords,
				{
					id,
					hash: hashOfPassword(readPassword(text)!, ownerKey),
					by: by.id,
					at,
					till: at + (isDevice ? DEVICE_GOOD_FOR_MS : PASSWORD_GOOD_FOR_MS),
					part,
					...(isDevice ? { person: by.id } : {}),
				},
			],
		},
		value: { id, password: text },
	};
};

const dropPassword = async (
	{ people }: Desk,
	asks: Asks,
	param: { id?: unknown } | undefined,
): Answer => {
	const by = mustBe(personOf(people, asks));
	const its = people.passwords.find(
		({ id, used }) => id === param?.id && !used,
	);
	if (its && its.by !== by.id && !isAtLeast(by.level, "coCommissioner")) {
		throw new Refused(NOT_THEIRS);
	}
	return {
		people: {
			...people,
			passwords: people.passwords.filter((password) => password !== its),
		},
	};
};

// Every other device of whoever asks is a viewer's from now on.
const signOut = async ({ people }: Desk, asks: Asks): Answer => {
	const by = mustBe(personOf(people, asks));
	return {
		people: {
			...change(people, by.id, {
				devices: withDevice(by, deviceOf(asks)).slice(0, 1),
			}),
			passwords: people.passwords.filter(
				({ used, person }) => used || person !== by.id,
			),
		},
	};
};

export const withPhones = (
	people: People,
	// (Undefined: whoever's they are.)
	id: string | undefined,
	uids: readonly string[],
	takes: boolean,
): People => ({
	...people,
	list: people.list.map((person) =>
		id !== undefined && person.id !== id
			? person
			: {
					...person,
					devices: person.devices.map(({ phone: had, ...device }) => {
						const is =
							device.uid !== undefined && uids.includes(device.uid)
								? takes
								: had;
						return is ? { ...device, phone: true as const } : device;
					}),
				},
	),
});

// The league isn't to wait for whoever asks, or it is again.
const away = async ({ people }: Desk, asks: Asks, param: unknown): Answer => {
	const by = mustBe(personOf(people, asks));
	need(typeof param === "boolean" && isGm(by));
	return {
		people: param ? goesAway(people, by.id) : isHere(people, by.id, Date.now()),
	};
};

// What whoever asks wants to be told about their team.
const alerts = async ({ people }: Desk, asks: Asks, param: unknown): Answer => {
	const by = mustBe(personOf(people, asks));
	const wanted = readGmAlerts(param);
	need(wanted !== undefined && isGm(by));
	return { people: change(people, by.id, { alerts: wanted }) };
};

// Whether this device of whoever asks takes notifications, and where: that is
// kept out of everybody's sight.
const phone = async (
	{ people, putPhone }: Desk,
	asks: Asks,
	param: unknown,
): Answer => {
	const by = mustBe(personOf(people, asks));
	const { uid } = asks;
	need(uid !== undefined && (param === null || isPhonePush(param)));
	const push = param === null ? undefined : (param as PhonePush);
	await putPhone(
		uid!,
		push && { endpoint: push.endpoint, p256dh: push.p256dh, auth: push.auth },
	);
	return { people: withPhones(people, by.id, [uid!], push !== undefined) };
};

const ASKED = {
	hello,
	password,
	give,
	makePassword,
	dropPassword,
	signOut,
	away,
	alerts,
	phone,
};
export const isOfPeople = (name: string): name is keyof typeof ASKED =>
	Object.hasOwn(ASKED, name);

export const playPeople = async (
	name: keyof typeof ASKED,
	desk: Desk,
	asks: Asks,
	param: any,
): Promise<{ people: People; value?: unknown; why?: string }> => {
	try {
		const done = await ASKED[name](desk, asks, param);
		await setTeams(done.people, desk.people);
		return done;
	} catch (error) {
		if (error instanceof Refused) {
			return {
				people: error instanceof Wrong ? error.people : desk.people,
				why: error.message,
			};
		}
		throw error;
	}
};
