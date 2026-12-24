// node build/trial/offseason.mjs CODE GMS GONE SECONDS: an offseason with that
// many robot GMs, the last GONE of them never there again once they've joined,
// an hour of it taking so many seconds. Each looks at the game two to six times
// a day, in a time zone of their own, and does what a GM does then: a pick,
// their board of free agents, a player re-signed, a roster put right, ready
// for the next few steps. Says when each part of it came, and who ended up
// away. (COMMISSIONER is its commissioner's key.)

import "../shims.ts";
import "../../src/worker/index.ts";
import { PHASE, PHASE_TEXT } from "../../src/common/constants.ts";
import { newRule } from "../../src/common/scheduleTime.ts";
import api from "../../src/worker/api/index.ts";
import { stepInFront } from "../../src/worker/core/sync/draftReady.ts";
import { idb } from "../../src/worker/db/index.ts";
import { g } from "../../src/worker/util/index.ts";
import { GoogleRoom } from "../google.ts";
import { applyVersion, openCopy, takeOverHooks } from "../league.ts";
import { google } from "./google.ts";
import {
	answerTo,
	askFor,
	newcomer,
	theCommissioner,
	type Somebody,
} from "./people.ts";

const [code, ...numbers] = process.argv.slice(2) as [string, ...string[]];
const [gms, gone, hourSeconds] = numbers.map(Number) as [
	number,
	number,
	number,
];
const HOUR_MS = hourSeconds * 1000;
const LONGEST_MS = 20 * 24 * HOUR_MS;
takeOverHooks();

const sleep = (ms: number) =>
	new Promise((resolve) => {
		setTimeout(resolve, ms);
	});

// The robots' copy of the league, following the room. One thing at a time.
const room = new GoogleRoom(google, code);
let now = await room.read();
let at = await openCopy(await room.fetchCopy(now.host.copy.path));
let last: Promise<unknown> = Promise.resolve();
const alone = <T>(action: () => Promise<T>): Promise<T> => {
	const next = last.then(action);
	last = next.catch(() => {});
	return next;
};

const startedAt = Date.now();
const hoursIn = () => (Date.now() - startedAt) / HOUR_MS;
const parts: string[] = [];
const catchUp = async () => {
	now = await room.read();
	while (at < now.version) {
		const version = (await room.fetchVersion(at + 1))!;
		at += 1;
		const before = g.get("phase");
		await applyVersion(at, version.action, version.serialized);
		if (g.get("phase") !== before) {
			parts.push(
				`${PHASE_TEXT[g.get("phase")]} after ${hoursIn().toFixed(0)} h`,
			);
			console.log(parts.at(-1));
		}
	}
};
await catchUp();

const asked = new Map<string, { yes: number; no: Map<string, number> }>();
const ask = async (
	{ who, key }: Somebody,
	tid: number,
	name: string,
	param: unknown,
) => {
	const id = await who.call(code, { type: "main", tid, name, param }, key!);
	const { why } = await answerTo(code, who, id);
	const count = asked.get(name) ?? { yes: 0, no: new Map() };
	asked.set(name, count);
	if (why === undefined) {
		count.yes += 1;
	} else {
		count.no.set(why, (count.no.get(why) ?? 0) + 1);
	}
};

const roster = async (tid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", tid)).sort(
		(a, b) => b.value - a.value,
	);
const as = async <T>(tid: number, action: () => Promise<T>) => {
	const had = g.get("userTid");
	g.setWithoutSavingToDB("userTid", tid);
	try {
		return await action();
	} finally {
		g.setWithoutSavingToDB("userTid", had);
	}
};

type Move = [name: string, param: unknown];
const whatToDo = async (tid: number): Promise<Move[]> => {
	await catchUp();
	const step = await stepInFront();
	const phase = g.get("phase");
	const moves: Move[] = [];
	const mine = await roster(tid);
	if (phase === PHASE.DRAFT && step?.onClockTid === tid) {
		const prospects = await idb.cache.players.indexGetAll(
			"playersByDraftYearRetiredYear",
			[[g.get("season")], [g.get("season"), Infinity]],
		);
		const best = prospects
			.filter((p) => p.tid === -2)
			.sort((a, b) => b.valueFuzz - a.valueFuzz)[0];
		if (best) {
			moves.push(["draftUser", best.pid]);
		}
	}
	if (phase === PHASE.RESIGN_PLAYERS) {
		for (const p of mine) {
			if (!p.contractDemand || Math.random() < 0.4) {
				continue;
			}
			const talks = await as(tid, () => api.main.getNegotiationProps(p.pid));
			const option =
				typeof talks === "string"
					? undefined
					: talks.contractOptions.find((o) => o.disabledReason === undefined);
			if (option) {
				moves.push([
					"acceptContractNegotiation",
					{ pid: p.pid, amount: option.amount * 1000, exp: option.exp },
				]);
				break;
			}
		}
	}
	if (phase === PHASE.FREE_AGENCY) {
		const free = (await roster(-1)).slice(0, 80);
		moves.push([
			"faBoardSet",
			free
				.sort(() => Math.random() - 0.5)
				.slice(0, 8)
				.map(({ pid }) => pid),
		]);
	}
	if (
		(phase === PHASE.PRESEASON || phase === PHASE.REGULAR_SEASON) &&
		mine.length > 15
	) {
		moves.push(["releasePlayer", { pids: mine.slice(15).map((p) => p.pid) }]);
	}
	if (step) {
		moves.push([
			"draftSetReady",
			{ untilStep: step.step + Math.floor(Math.random() * 4) },
		]);
	}
	return moves;
};

const boss = await theCommissioner(code);
let isOver = false;
const awake = (hour: number) => ((hour % 24) + 24) % 24 < 16;
const live = async (tid: number, gm: Somebody) => {
	const zone = Math.floor(Math.random() * 24);
	const looksADay = 2 + Math.floor(Math.random() * 5);
	while (!isOver) {
		await sleep((Math.random() * 2 * 16 * HOUR_MS) / looksADay);
		while (!awake(hoursIn() + zone)) {
			await sleep(HOUR_MS / 4);
		}
		if (isOver) {
			break;
		}
		try {
			for (const [name, param] of await alone(() => whatToDo(tid))) {
				await ask(gm, tid, name, param);
			}
		} catch (error) {
			console.log(`GM ${tid}: ${(error as Error).message.slice(0, 200)}`);
		}
	}
};
const people: Somebody[] = [];
for (let tid = 0; tid < gms; tid += 6) {
	people.push(
		...(await Promise.all(
			Array.from({ length: Math.min(6, gms - tid) }, (_, i) =>
				newcomer(code, boss, `Robot ${tid + i}`, { team: { tid: tid + i } }),
			),
		)),
	);
}
// (A time of day doesn't come any sooner in a shorter day.)
await ask(boss, 0, "updateGameAttributesGodMode", {
	draftStart: "ready",
	draftPickTime: [(2 * hourSeconds) / 60],
	draftClock: "",
});
await askFor(code, boss, "autoPlay", {
	enabled: true,
	rules: [{ ...newRule(), mode: "every", everyMinutes: 24 * 60 }],
	limits: {
		step: (24 * hourSeconds) / 3600,
		faDay: (4 * hourSeconds) / 3600,
	},
	timeZone: "America/New_York",
});
console.log(`${gms} GMs in, ${gone} of them gone`);
const living = people
	.slice(0, gms - gone)
	.map((person, tid) => live(tid, person));
const till = Date.now() + LONGEST_MS;
while (g.get("phase") !== PHASE.REGULAR_SEASON && Date.now() < till) {
	await alone(catchUp);
	await sleep(1000);
}
isOver = true;
console.log(
	g.get("phase") === PHASE.REGULAR_SEASON
		? `The season is on, ${(hoursIn() / 24).toFixed(1)} days on`
		: `STUCK in ${PHASE_TEXT[g.get("phase")]}`,
);
await Promise.race([Promise.all(living), sleep(20_000)]);
const { host } = await room.read();
console.log(
	`Away: ${host
		.people!.list.flatMap(({ away, team }) => (away ? team!.tid : []))
		.join(", ")}`,
);
for (const [name, { yes, no }] of asked) {
	console.log(`${name}: ${yes} done`, Object.fromEntries(no));
}
const sizes = await Promise.all(
	Array.from({ length: 30 }, async (_, tid) => (await roster(tid)).length),
);
console.log(`Rosters: ${Math.min(...sizes)} to ${Math.max(...sizes)}`);
process.exit(0);
