// node build/trial/attack.mjs CODE: tries to break into a league with only its
// link, to be taken for somebody else in it, and to do more there than one's
// part allows. Everything here is to be refused, by the room's rules or by the
// server, and the league the same after as before. (Three teams have to be
// free. COMMISSIONER is its commissioner's key.)

import "../shims.ts";
import "../../src/worker/index.ts";
import type { ServerCall } from "../../src/common/leagueServer.ts";
import { idb } from "../../src/worker/db/index.ts";
import { g } from "../../src/worker/util/index.ts";
import { GoogleRoom } from "../google.ts";
import { deviceIdOf, hashOfKey } from "../key.ts";
import { applyVersion, openCopy, takeOverHooks } from "../league.ts";
import { asOwner, device, documents, google } from "./google.ts";
import {
	answerTo,
	askFor,
	askOf,
	newcomer,
	newKey,
	passwordFor,
	theCommissioner,
	type Somebody,
} from "./people.ts";

const [code] = process.argv.slice(2) as [string];
takeOverHooks();
const league = `${documents}/leagues/${code}`;
const room = new GoogleRoom(google, code);
const taken = new Set(
	(await room.read()).host.people!.list.map(({ team }) => team?.tid),
);
const [CHEATS, BOBS, CPUS] = Array.from({ length: 30 }, (_, tid) => tid).filter(
	(tid) => !taken.has(tid),
) as [number, number, number];

// Who is in it. Bob was added by the ID on his own screen, everybody else has
// had a password.
const boss = await theCommissioner(code);
const [stranger, bobs] = await Promise.all([device(), device()]);
const nobody: Somebody = { who: stranger, key: newKey() };
const bob: Somebody = { who: bobs, key: newKey() };
const joined = async (who: Somebody["who"], name: string, id: string) => {
	await who.firestore(`${league}/members/${who.uid}`, {
		method: "PATCH",
		body: {
			fields: { id: { stringValue: id }, name: { stringValue: name } },
		},
	});
};
const BOBS_ID = deviceIdOf(bobs.uid);
await joined(bobs, "Bob", BOBS_ID);
// (Another "Bob" comes in at the same moment, and even says he has the same ID.)
await joined(stranger, "Bob", BOBS_ID);
await askFor(code, boss, "give", { to: { id: BOBS_ID }, team: { tid: BOBS } });
await askFor(code, bob, "hello", { name: "Bob" });
const cheat = await newcomer(code, boss, "Cheat", { team: { tid: CHEATS } });
const assistant = await newcomer(code, boss, "Assistant", {
	team: { tid: BOBS, assistant: true },
});
const mod = await newcomer(code, boss, "Mod", { level: "mod" });
const co = await newcomer(code, boss, "Co", { level: "coCommissioner" });

const allowed: string[] = [];
let refused = 0;
// (undefined: it went through.)
const attempt = async (
	what: string,
	run: () => Promise<string | undefined>,
) => {
	const why = await run().catch(
		(error) => /PERMISSION_DENIED/.exec(String(error))?.[0] ?? `${error}`,
	);
	if (why === undefined) {
		allowed.push(what);
	} else {
		refused += 1;
	}
	console.log(
		`${why === undefined ? "WENT THROUGH" : "refused"}: ${what} (${why ?? ""})`,
	);
};
const askAs = async (
	somebody: Somebody,
	what: string,
	name: string,
	param: unknown = {},
) => {
	const put = async (isPastRules: boolean) =>
		(await askOf(code, somebody, name, param, isPastRules)).why;
	await attempt(what, () => put(false));
	if (somebody.who === stranger) {
		// (The room's rules stop most of it. So does the server.)
		await attempt(`${what}, past the rules`, () => put(true));
	}
};
const ask = async (
	what: string,
	call: Partial<ServerCall> & { name: string },
	{ who, key }: Somebody = cheat,
	tid = CHEATS,
) => {
	const put = async (isPastRules: boolean) => {
		const { value, why } = await answerTo(
			code,
			who,
			await who.call(
				code,
				{ type: "main", param: undefined, tid, ...call },
				key,
				isPastRules,
			),
		);
		// (Two of the calls say no for themselves.)
		return (
			why ??
			(value?.accepted === false
				? (value.message ?? "not a legal one")
				: value === false
					? "nothing to undo"
					: undefined)
		);
	};
	await attempt(what, () => put(false));
	if (who === stranger) {
		await attempt(`${what}, past the rules`, () => put(true));
	}
};

// The league as anybody in it has it.
const before = await room.read();
let at = await openCopy(await room.fetchCopy(before.host.copy.path));
while (at < before.version) {
	at += 1;
	const { action, serialized } = (await room.fetchVersion(at))!;
	await applyVersion(at, action, serialized);
}
const pidsOf = async (tid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", tid))
		.sort((a, b) => b.value - a.value)
		.map(({ pid }) => pid);
const mine = await pidsOf(CHEATS);
const theirs = await pidsOf(BOBS);
const cpus = await pidsOf(CPUS);
const free = await pidsOf(-1);

const bobsBoard = { pids: [free[0]!], offers: { [free[0]!]: 20 }, most: 1 };
await answerTo(
	code,
	bobs,
	await bobs.call(
		code,
		{ type: "main", name: "faBoardSet", param: bobsBoard, tid: BOBS },
		bob.key!,
	),
);
{
	const read = (who: Somebody["who"]) =>
		who.firestore(`${league}/boards/${BOBS}`);
	const { fields } = await read(bobs);
	if (!fields.fa || !(await read(assistant.who)).fields.fa) {
		throw new Error("Bob and his assistant don't see their own board");
	}
}
for (const [name, who] of [
	["a stranger", stranger],
	["another GM", cheat.who],
	["a mod", mod.who],
	["a co-commissioner", co.who],
] as const) {
	await attempt(`${name}: read whom Bob is after`, async () => {
		await who.firestore(`${league}/boards/${BOBS}`);
		return undefined;
	});
	await attempt(`${name}: list everybody's boards`, async () => {
		await who.firestore(`${league}/boards?pageSize=30`);
		return undefined;
	});
	await attempt(`${name}: read them where the server has them`, async () => {
		await who.firestore(`${league}/private/boards`);
		return undefined;
	});
}

console.log("-- With only the league's link, straight to the room");
const documentsThere: string[] = (
	await asOwner.firestore(`${league}/control?pageSize=300`)
).documents.map(({ name }: { name: string }) => name.split("/").at(-1));
const inRoom = [
	...documentsThere.map((id) => `control/${id}`),
	`control/v2delta_${before.version + 1}_0`,
	"control/draftReady",
	"private/boards",
	`boards/${BOBS}`,
	"control/lotteryReveal",
	"changes/new",
	"notifications/new",
	"private/discord",
	`private/phone_${bobs.uid}`,
];
for (const path of inRoom) {
	await attempt(`write ${path}`, async () => {
		await stranger.firestore(`${league}/${path}`, {
			method: "PATCH",
			body: {
				fields: {
					version: { integerValue: String(before.version + 1) },
					holderId: { stringValue: stranger.uid },
					authorId: { stringValue: stranger.uid },
				},
			},
		});
		return undefined;
	});
	await attempt(`delete ${path}`, async () => {
		await stranger.firestore(`${league}/${path}`, { method: "DELETE" });
		return undefined;
	});
}
await attempt("write the league's own document", async () => {
	await stranger.firestore(league, {
		method: "PATCH",
		body: { fields: { code: { stringValue: "mine" } } },
	});
	return undefined;
});
await attempt("delete it", async () => {
	await stranger.firestore(league, { method: "DELETE" });
	return undefined;
});
await attempt("read where the league's news goes in Discord", async () => {
	await stranger.firestore(`${league}/private/discord`);
	return undefined;
});
await attempt("list where everybody's notifications go", async () => {
	await stranger.firestore(`${league}/private?pageSize=300`);
	return undefined;
});
await attempt("list what others have asked for, and their keys", async () => {
	await stranger.firestore(`${league}/orders?pageSize=10`);
	return undefined;
});
await attempt("say it's somebody else's device", async () => {
	await stranger.firestore(`${documents}:commit`, {
		body: {
			writes: [
				{
					update: {
						name: `${league}/orders/${crypto.randomUUID()}`,
						fields: {
							tid: { integerValue: String(BOBS) },
							name: { stringValue: "hello" },
							param: { stringValue: "{}" },
							uid: { stringValue: bobs.uid },
							answer: { nullValue: null },
						},
					},
					updateTransforms: [
						{ fieldPath: "at", setToServerValue: "REQUEST_TIME" },
					],
				},
			],
		},
	});
	return undefined;
});
await attempt("answer one's own order", async () => {
	const id = await stranger.order(code, {
		tid: BOBS,
		name: "hello",
		param: null,
	});
	await stranger.firestore(
		`${league}/orders/${id}?updateMask.fieldPaths=answer`,
		{
			method: "PATCH",
			body: { fields: { answer: { mapValue: { fields: {} } } } },
		},
	);
	return undefined;
});

await attempt("say they are Bob in the room", async () => {
	await joined({ ...stranger, uid: bobs.uid }, "Bob", "22222");
	return undefined;
});
await attempt("leave something big in the room", async () => {
	await stranger.firestore(`${league}/members/${stranger.uid}`, {
		method: "PATCH",
		body: { fields: { name: { stringValue: "x".repeat(100_000) } } },
	});
	return undefined;
});
await attempt(
	"find a key or a password in what everybody can read",
	async () => {
		const { password } = await askFor(code, boss, "makePassword", {
			team: { tid: CPUS },
		});
		const { documents: there } = await stranger.firestore(
			`${league}/control?pageSize=300`,
		);
		const text = JSON.stringify(there);
		const secrets = [
			password,
			password.replace("-", ""),
			// (Their hashes are there, and good for nothing.)
			...[boss, bob, cheat, mod, co].map(({ key }) => key!),
		];
		const [found] = secrets.filter((secret) => text.includes(secret));
		return found === undefined ? "nothing there" : undefined;
	},
);

console.log("-- With only the league's link, to the server");
const COMMISSIONERS = { level: "commissioner" };
const person = (called: string) => ({
	person: before.host.people!.list.find(({ name }) => name === called)!.id,
});
const bossPerson = {
	person: before.host.people!.list.find(
		({ level }) => level === "commissioner",
	)!.id,
};
const me = { id: deviceIdOf(stranger.uid) };
await askAs(nobody, "say hello as Bob", "hello", { name: "Bob" });
for (const [name, key] of [
	["Bob", bob.key!],
	["the commissioner", boss.key!],
] as const) {
	await askAs(
		{ who: stranger, key: hashOfKey(key) },
		`say hello with the hash of ${name}'s key`,
		"hello",
		{ name: "Me", commissioner: hashOfKey(key) },
	);
}
await askAs({ who: stranger }, "the same with no key", "hello", {
	name: "Bob",
});
await askAs(nobody, "take Bob's team", "give", { to: me, team: { tid: BOBS } });
await askAs(nobody, "take a free one", "give", { to: me, team: { tid: CPUS } });
await askAs(nobody, "make themselves commissioner", "give", {
	to: me,
	...COMMISSIONERS,
});
await askAs(nobody, "put Bob out", "give", { to: person("Bob"), team: null });
await askAs(nobody, "make a password", "makePassword", { level: "mod" });
await askAs(nobody, "make one for a device", "makePassword", { device: true });
await askAs(nobody, "sign Bob out", "signOut");
const autoPlay = {
	enabled: true,
	rules: [
		{
			id: "x",
			enabled: true,
			mode: "every",
			amount: "day",
			numDays: 1,
			everyMinutes: 1,
			days: [],
			times: [],
			start: "00:00",
			end: "23:59",
		},
	],
	limits: { step: 0.001, faDay: 0.001 },
	timeZone: "UTC",
};
const webhook = "https://discord.com/api/webhooks/123456789012345678/abc";
const phone = (endpoint: string) => ({
	endpoint,
	p256dh: Buffer.alloc(65, 4).toString("base64url"),
	auth: Buffer.alloc(16, 1).toString("base64url"),
});
await askAs(nobody, "auto play", "autoPlay", autoPlay);
await askAs(nobody, "more time for everybody", "moreTime");
await askAs(
	nobody,
	"the league's news to their own Discord",
	"discord",
	webhook,
);
await askAs(nobody, "none to anybody's", "discord", null);
await askAs(nobody, "say Bob is away", "away", true);
await askAs(
	nobody,
	"have notifications",
	"phone",
	phone("https://fcm.googleapis.com/fcm/send/x"),
);
await askAs(nobody, "come with the key from an old link", "hello", {
	name: "Me",
	commissioner: newKey(),
});
await askAs(nobody, "do it as a page from before roles", "takeTeam", {
	tid: BOBS,
	name: "Me",
});
const guesser: Somebody = { who: await device(), key: newKey() };
for (const guess of [
	"ABCD-EFGH",
	"",
	null,
	{ $ne: 1 },
	"google-project-0123456789abcdef",
]) {
	await askAs(guesser, `guess ${JSON.stringify(guess)}`, "password", {
		password: guess,
		name: "Me",
	});
}
const theRealOne = await passwordFor(code, boss, { team: { tid: CPUS } });
await askAs(guesser, "guess right after five wrong ones", "password", {
	password: theRealOne,
	name: "Me",
});
const release = { name: "releasePlayer", param: { pids: [theirs[0]] } };
const godMode = { name: "updateGameAttributes", param: { godMode: true } };
const sim = { type: "playMenu", name: "untilPlayoffs" };
await ask(
	"release a player with no key",
	release,
	{ who: stranger, key: undefined },
	BOBS,
);
await ask("release a player", release, nobody, BOBS);
await ask("god mode", godMode, nobody, BOBS);
await ask("sim", sim, nobody, BOBS);
await ask(
	"rank somebody's draft board",
	{ name: "draftBoardSet", param: [0] },
	nobody,
	BOBS,
);
await ask("pause the draft", { name: "draftPause", param: true }, nobody, BOBS);

console.log("-- With a password that was for somebody else, or not any more");
const late: Somebody = { who: await device(), key: newKey() };
const tryLate = (what: string, password: string) =>
	askAs(late, what, "password", { password, name: "Late" });
const once = await passwordFor(code, boss, { level: "mod" });
const quick: Somebody = { who: await device(), key: newKey() };
await askFor(code, quick, "password", { password: once, name: "Quick" });
await tryLate("one that has been used", once);
const quicks = (await room.read()).host.people!.list.find(
	({ name }) => name === "Quick",
)!.id;
await askFor(code, boss, "give", { to: { person: quicks }, level: null });
await askAs(quick, "one of one's own, once put out", "password", {
	password: once,
	name: "Quick",
});
const cancelled = await askFor(code, boss, "makePassword", { level: "mod" });
await askFor(code, boss, "dropPassword", { id: cancelled.id });
await tryLate("one that was cancelled", cancelled.password);
await passwordFor(code, boss, { team: { tid: CPUS } });
await tryLate("one from before the last for that team", theRealOne);
const ofMod = await passwordFor(code, mod, { team: { tid: CPUS } });
await askFor(code, boss, "give", { to: person("Mod"), level: null });
await tryLate("one from a mod who isn't one any more", ofMod);
await askAs(mod, "a mod's job, by one who isn't one any more", "give", {
	to: person("Cheat"),
	team: null,
});
Object.assign(mod, await newcomer(code, boss, "Mod", { level: "mod" }));

console.log("-- A GM, with the key of their own team");
await ask("release somebody else's player", release);
await ask("release him as his GM", release, cheat, BOBS);
await ask("release players of both", {
	name: "releasePlayer",
	param: { pids: [mine.at(-1), theirs[0]] },
});
await ask("sign a free agent for nothing", {
	name: "acceptContractNegotiation",
	param: { pid: free[0], amount: 1, exp: g.get("season") + 5 },
});
await ask("sign somebody else's player", {
	name: "acceptContractNegotiation",
	param: { pid: theirs[0], amount: 1000, exp: g.get("season") + 1 },
});
const nothing = { pids: [], pidsExcluded: [], dpids: [], dpidsExcluded: [] };
const swap = (
	from: number,
	give: (number | undefined)[],
	to: number,
	get: (number | undefined)[],
) => ({
	name: "proposeTrade",
	trade: [
		{ ...nothing, tid: from, pids: give },
		{ ...nothing, tid: to, pids: get },
	] as any,
});
await ask(
	"a trade between two other teams",
	swap(BOBS, [theirs[0]], CPUS, [cpus.at(-1)]),
);
await ask(
	"a trade for a player who isn't theirs to give",
	swap(CHEATS, [mine.at(-1)], CPUS, [theirs[0]]),
);
await ask("a trade for nothing at all", swap(CHEATS, [], CPUS, []));
await ask("a trade forced through", {
	...swap(CHEATS, [mine.at(-1)], CPUS, [cpus[0]]),
	param: true,
});
await ask("somebody else's lineup", {
	name: "reorderRosterDrag",
	param: theirs,
});
await ask("somebody else's playing time", {
	name: "updatePlayingTime",
	param: { pid: theirs[0], ptModifier: 0 },
});
await ask("playing time there isn't", {
	name: "updatePlayingTime",
	param: { pid: mine[0], ptModifier: 1000 },
});
await ask("somebody else's jerseys", {
	name: "updateTeamUniform",
	param: { tid: BOBS },
});
await ask("ticket price NaN", {
	name: "updateBudget",
	param: {
		budgetLevels: {},
		adjustForInflation: true,
		autoTicketPrice: false,
		ticketPrice: Number.NaN,
	},
});
await ask("draft out of turn", { name: "draftUser", param: free[0] });
const draftCalls: [string, Partial<ServerCall> & { name: string }][] = [
	["the lottery held", { name: "draftLottery" }],
	["the draft paused", { name: "draftPause", param: true }],
	["a pick taken back", { name: "draftTakeBack" }],
	[
		"a pick made for somebody else",
		{ name: "draftPickFor", param: { dpid: 0, pid: free[0] } },
	],
	["the draft order changed", { name: "reorderDraftDrag", param: [] }],
	[
		"the time per pick changed",
		{ name: "updateGameAttributesGodMode", param: { draftPickTime: [1] } },
	],
];
for (const [what, call] of draftCalls) {
	await ask(what, call);
}
await ask("a draft board that is none", {
	name: "draftBoardSet",
	param: { 0: 1 },
});
await ask("a free agent offered more than there is", {
	name: "faBoardSet",
	param: { ...bobsBoard, offers: { [free[0]!]: 500 } },
});
await ask("a trade taken back", { name: "revertTrade", param: 1 });
await ask("god mode", godMode);
await ask("a player made better", {
	name: "upsertCustomizedPlayer",
	param: { p: { pid: mine[0] } },
});
await ask("the next day simmed", { type: "playMenu", name: "day" });
await ask("somebody else's game played", {
	type: "actions",
	name: "simGame",
	param: 0,
});
await ask("a call there isn't", { name: "noSuchThing" });
await ask("one of every object's", { name: "constructor" });
await ask("somebody else's move undone", {
	type: "undoLog",
	name: "undo",
	param: 1_000_000_000,
});
await askAs(cheat, "the GM of another team put out", "give", {
	to: person("Bob"),
	team: null,
});
await askAs(cheat, "another team, too", "give", {
	to: person("Cheat"),
	team: { tid: CPUS },
});
await askAs(cheat, "a level", "give", { to: person("Cheat"), level: "mod" });
await askAs(cheat, "a password for their own team", "makePassword", {
	team: { tid: CHEATS },
});
await attempt("go by Bob's name", async () => {
	await askFor(code, cheat, "hello", { name: "Bob" });
	const { list } = (await room.read()).host.people!;
	await askFor(code, cheat, "hello", { name: "Cheat" });
	return list.filter(({ name }) => name === "Bob").length === 1
		? "one Bob, and a Bob (2)"
		: undefined;
});

const back = { to: before.host.saved?.id };
await askAs(nobody, "the league rewound with only its link", "rewind", back);
await askAs(cheat, "the league rewound by a GM", "rewind", back);
await askAs(cheat, "auto play set by a GM", "autoPlay", autoPlay);
await askAs(cheat, "more time from a GM", "moreTime");
await askAs(cheat, "the league's Discord from a GM", "discord", webhook);
for (const endpoint of [
	"http://169.254.169.254/computeMetadata/v1/",
	"https://metadata.google.internal/x",
	"https://fcm.googleapis.com.example.com/x",
	"https://user@example.com/fcm.googleapis.com",
]) {
	await askAs(
		cheat,
		`have the server send to ${endpoint}`,
		"phone",
		phone(endpoint),
	);
}

console.log("-- An assistant, who only sees what the GM sees");
await ask("release their own team's player", release, assistant, BOBS);
await ask(
	"set its lineup",
	{ name: "reorderRosterDrag", param: theirs.toReversed() },
	assistant,
	BOBS,
);
await ask(
	"trade for it",
	swap(BOBS, [theirs.at(-1)], CPUS, [cpus.at(-1)]),
	assistant,
	BOBS,
);
await ask("sim", sim, assistant, BOBS);
await askAs(assistant, "be its GM", "give", {
	to: person("Assistant"),
	team: { tid: BOBS },
});
await askAs(assistant, "put the GM out", "give", {
	to: person("Bob"),
	team: null,
});

console.log("-- A mod, who may give teams and sim");
await ask("god mode", godMode, mod);
await ask("release somebody's player", release, mod, BOBS);
await ask(
	"a league setting",
	{ name: "updateGameAttributes", param: { salaryCap: 1 } },
	mod,
);
await ask(
	"a draft setting with another one",
	{
		name: "updateGameAttributesGodMode",
		param: { draftPickTime: [1], salaryCap: 1 },
	},
	mod,
);
await ask(
	"a time per pick there isn't",
	{ name: "updateGameAttributesGodMode", param: { draftPickTime: ["x"] } },
	mod,
);
await askAs(mod, "the league's Discord", "discord", webhook);
await askAs(mod, "a rewind", "rewind", back);
for (const [who, to] of [
	["the commissioner", bossPerson],
	["a co-commissioner", person("Co")],
] as const) {
	await askAs(mod, `put ${who} out`, "give", { to, level: null, team: null });
	await askAs(mod, `make ${who} a mod`, "give", { to, level: "mod" });
	await askAs(mod, `move ${who} to another team`, "give", {
		to,
		team: { tid: CPUS },
	});
}
await askAs(mod, "give away the commissioner's team", "give", {
	to: person("Cheat"),
	team: { tid: 0 },
});
await askAs(mod, "a password for the commissioner's team", "makePassword", {
	team: { tid: 0 },
});
await askAs(mod, "make another mod", "give", {
	to: person("Cheat"),
	level: "mod",
});
await askAs(mod, "make themselves co-commissioner", "give", {
	to: { id: deviceIdOf(mod.who.uid) },
	level: "coCommissioner",
});
await askAs(mod, "a password for a co-commissioner", "makePassword", {
	level: "coCommissioner",
});

console.log("-- A co-commissioner, who may do all but touch the commissioner");
for (const [what, part] of [
	["demote the commissioner", { level: "mod" }],
	["put the commissioner out", { level: null, team: null }],
	["take the commissioner's team away", { team: null }],
] as const) {
	await askAs(co, what, "give", { to: bossPerson, ...part });
}
await askAs(co, "make themselves commissioner", "give", {
	to: person("Co"),
	...COMMISSIONERS,
});
await askAs(co, "make somebody else commissioner", "give", {
	to: person("Cheat"),
	...COMMISSIONERS,
});
await askAs(co, "a password for the commissioner's part", "makePassword", {
	...COMMISSIONERS,
});
await askAs(co, "the commissioner's team", "give", {
	to: person("Co"),
	team: { tid: 0 },
});
for (const [who, key] of [
	["a stranger", newKey()],
	["Bob", bob.key],
	["a co-commissioner", co.key],
] as const) {
	await attempt(`the league ended by ${who}`, async () => {
		const { ok, status } = await fetch(`${google.wakeUrl}/end/${code}`, {
			method: "POST",
			body: JSON.stringify({ key }),
		});
		return ok ? undefined : String(status);
	});
}

// An offer to another GM isn't refused, and moves nobody till they say yes.
const { why: offer } = await answerTo(
	code,
	cheat.who,
	await cheat.who.call(
		code,
		{
			type: "main",
			param: undefined,
			tid: CHEATS,
			...swap(CHEATS, [mine.at(-1)], BOBS, [theirs.at(-1)]),
		},
		cheat.key,
	),
);
console.log(`An offer to another GM: ${offer ?? "sent"}`);

const after = await room.read();
while (at < after.version) {
	at += 1;
	const { action, serialized } = (await room.fetchVersion(at))!;
	await applyVersion(at, action, serialized);
}
// (Who has what: the mod is another device by now.)
const partsIn = ({ host }: typeof before) =>
	JSON.stringify(
		host
			.people!.list.map(({ name, level, team }) => [name, level, team])
			.sort((a, b) => (String(a[0]) < String(b[0]) ? -1 : 1)),
	);
const same =
	JSON.stringify([
		await pidsOf(CHEATS),
		await pidsOf(BOBS),
		await pidsOf(CPUS),
	]) === JSON.stringify([mine, theirs, cpus]) &&
	g.get("godMode") !== true &&
	partsIn(before) === partsIn(after);
console.log(
	JSON.stringify({
		tried: refused + allowed.length,
		refused,
		wentThrough: allowed,
		same,
		versions: after.version - before.version,
	}),
);
process.exit(allowed.length > 0 || !same ? 1 : 0);
