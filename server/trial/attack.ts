// node build/trial/attack.mjs CODE: tries to break into a league with only its
// link, and to cheat in it with a team of one's own. Everything here is to be
// refused, by the room's rules or by the server, and the league the same after
// as before. (Three teams have to be free.)

import "../shims.ts";
import "../../src/worker/index.ts";
import type { ServerCall } from "../../src/common/leagueServer.ts";
import {
	decompressSerialized,
	deserializeChangeset,
} from "../../src/worker/core/sync/serialize.ts";
import { idb } from "../../src/worker/db/index.ts";
import { g } from "../../src/worker/util/index.ts";
import { GoogleRoom } from "../google.ts";
import { hashOfKey } from "../key.ts";
import { applyVersion, openCopy, takeOverHooks } from "../league.ts";
import { asOwner, device, documents, google } from "./google.ts";

const [code] = process.argv.slice(2) as [string];
takeOverHooks();
const league = `${documents}/leagues/${code}`;
const [stranger, cheat, other] = await Promise.all([
	device(),
	device(),
	device(),
]);
const cheatsKey = hashOfKey(crypto.randomUUID());
const othersKey = hashOfKey(crypto.randomUUID());
const room = new GoogleRoom(google, code);
const { seats = {} } = (await room.read()).host;
const [CHEATS, OTHERS, CPUS] = Array.from(
	{ length: 30 },
	(_, tid) => tid,
).filter((tid) => !seats[tid]?.name) as [number, number, number];

type Device = typeof stranger;
const answerTo = async (who: Device, id: string) => {
	void who.wake(code).catch(() => {});
	for (;;) {
		const { answer } = (await who.firestore(`${league}/orders/${id}`)).fields;
		const fields = answer.mapValue?.fields;
		if (fields) {
			if (fields.ok.booleanValue !== true) {
				return fields.why.stringValue as string;
			}
			// (Two of the calls say no for themselves.)
			const value =
				fields.value &&
				deserializeChangeset(
					await decompressSerialized(fields.value.stringValue),
				);
			return value?.accepted === false
				? ((value.message ?? "not a legal one") as string)
				: value === false
					? "nothing to undo"
					: undefined;
		}
		await new Promise((resolve) => {
			setTimeout(resolve, 200);
		});
	}
};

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
const ask = (
	what: string,
	call: Partial<ServerCall> & { name: string },
	{ who, key, tid }: { who: Device; key?: string; tid: number } = {
		who: cheat,
		key: cheatsKey,
		tid: CHEATS,
	},
) =>
	attempt(what, async () =>
		answerTo(
			who,
			await who.call(
				code,
				{ type: "main", param: undefined, tid, ...call },
				key,
			),
		),
	);

for (const [who, tid, key] of [
	[cheat, CHEATS, cheatsKey],
	[other, OTHERS, othersKey],
] as const) {
	const id = await who.order(code, {
		tid,
		name: "takeTeam",
		param: { tid, name: `GM ${tid}` },
		key,
	});
	const why = await answerTo(who, id);
	if (why !== undefined) {
		throw new Error(`Team ${tid}: ${why}`);
	}
}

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
const theirs = await pidsOf(OTHERS);
const cpus = await pidsOf(CPUS);
const free = await pidsOf(-1);

console.log("-- With only the league's link, straight to the room");
const documentsThere: string[] = (
	await asOwner.firestore(`${league}/control?pageSize=300`)
).documents.map(({ name }: { name: string }) => name.split("/").at(-1));
const inRoom = [
	...documentsThere.map((id) => `control/${id}`),
	`control/v2delta_${before.version + 1}_0`,
	"control/draftReady",
	"control/faBoard",
	"changes/new",
	"notifications/new",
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
							tid: { integerValue: String(OTHERS) },
							name: { stringValue: "takeTeam" },
							param: { stringValue: "{}" },
							uid: { stringValue: other.uid },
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
		tid: OTHERS,
		name: "takeTeam",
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

console.log("-- With only the league's link, to the server");
const nobody = { who: stranger, tid: OTHERS };
const wrongKey = { ...nobody, key: hashOfKey("a guess") };
const seat = async (what: string, name: string, param: unknown, key?: string) =>
	attempt(what, async () =>
		answerTo(
			stranger,
			await stranger.order(code, { tid: OTHERS, name, param, key }),
		),
	);
await seat(
	"take a team that somebody has",
	"takeTeam",
	{ tid: OTHERS, name: "Me" },
	hashOfKey("a guess"),
);
await seat("put its GM out", "freeTeam", { tid: OTHERS });
await seat(
	"put them out with a guess",
	"freeTeam",
	{ tid: OTHERS },
	wrongKey.key,
);
await seat(
	"take one there isn't",
	"takeTeam",
	{ tid: 999, name: "Me" },
	wrongKey.key,
);
await seat("auto play", "autoPlay", {
	enabled: true,
	rules: [],
	timeZone: "UTC",
});
const release = { name: "releasePlayer", param: { pids: [theirs[0]] } };
await ask("release a player with no key", release, nobody);
await ask("release a player with a guess", release, wrongKey);
await ask(
	"god mode",
	{ name: "updateGameAttributes", param: { godMode: true } },
	wrongKey,
);
await ask("sim", { type: "playMenu", name: "untilPlayoffs" }, nobody);

console.log("-- A GM, with the key of their own team");
await ask("release somebody else's player", release);
await ask("release him as his GM", release, {
	who: cheat,
	key: cheatsKey,
	tid: OTHERS,
});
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
	swap(OTHERS, [theirs[0]], CPUS, [cpus.at(-1)]),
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
	param: { tid: OTHERS },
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
await ask("god mode", {
	name: "updateGameAttributes",
	param: { godMode: true },
});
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
await attempt("the GM of another team put out", async () =>
	answerTo(
		cheat,
		await cheat.order(code, {
			tid: CHEATS,
			name: "freeTeam",
			param: { tid: OTHERS },
			key: cheatsKey,
		}),
	),
);

for (const [what, who, key] of [
	["the league rewound with only its link", stranger, undefined],
	["the league rewound by a GM", cheat, cheatsKey],
] as const) {
	await attempt(what, async () =>
		answerTo(
			who,
			await who.order(code, {
				tid: CHEATS,
				name: "rewind",
				param: { to: before.host.saved?.id, team: othersKey },
				key,
			}),
		),
	);
}

// An offer to another GM isn't refused, and moves nobody till they say yes.
const offer = await answerTo(
	cheat,
	await cheat.call(
		code,
		{
			type: "main",
			param: undefined,
			tid: CHEATS,
			...swap(CHEATS, [mine.at(-1)], OTHERS, [theirs.at(-1)]),
		},
		cheatsKey,
	),
);
console.log(`An offer to another GM: ${offer ?? "sent"}`);

const after = await room.read();
while (at < after.version) {
	at += 1;
	const { action, serialized } = (await room.fetchVersion(at))!;
	await applyVersion(at, action, serialized);
}
const same =
	JSON.stringify([
		await pidsOf(CHEATS),
		await pidsOf(OTHERS),
		await pidsOf(CPUS),
	]) === JSON.stringify([mine, theirs, cpus]) &&
	g.get("godMode") !== true &&
	JSON.stringify(before.host.seats) === JSON.stringify(after.host.seats);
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
