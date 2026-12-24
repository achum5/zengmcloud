// node build/trial/robots.mjs CODE GMS MOVES SECONDS: robot GMs, each signed in
// as a device of its own, making that many moves each over so many seconds from
// what a real copy of the league shows. Says how long the answers took, by
// Google's clock.

import "../shims.ts";
import "../../src/worker/index.ts";
import { player } from "../../src/worker/core/index.ts";
import { idb } from "../../src/worker/db/index.ts";
import { g } from "../../src/worker/util/index.ts";
import { GoogleRoom } from "../google.ts";
import { applyVersion, openCopy, takeOverHooks } from "../league.ts";
import { asOwner, device, documents, google } from "./google.ts";

const [code, gms, moves, seconds] = process.argv.slice(2) as [
	string,
	string,
	string,
	string,
];
const ANSWERED_WITHIN_MS = 120_000;
takeOverHooks();

const sleep = (ms: number) =>
	new Promise((resolve) => {
		setTimeout(resolve, ms);
	});
const oneOf = <T>(list: readonly T[]) =>
	list[Math.floor(Math.random() * list.length)]!;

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
const catchUp = async () => {
	now = await room.read();
	while (at < now.version) {
		const version = (await room.fetchVersion(at + 1))!;
		at += 1;
		await applyVersion(at, version.action, version.serialized);
	}
};
await catchUp();
let following = true;
const follow = async () => {
	while (following) {
		await alone(catchUp);
		await sleep(1000);
	}
};

const roster = async (tid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", tid)).sort(
		(a, b) => b.value - a.value,
	);
const signing = async (tid: number) => {
	const had = g.get("userTid");
	g.setWithoutSavingToDB("userTid", tid);
	try {
		const free = (await roster(-1)).slice(0, 25);
		for (const p of free.sort(() => Math.random() - 0.5)) {
			const mood = await player.moodInfo(p, tid);
			if (mood.willing && mood.contractAmount <= g.get("minContract") + 200) {
				return {
					pid: p.pid,
					amount: mood.contractAmount,
					exp: g.get("season") + 1,
				};
			}
		}
	} finally {
		g.setWithoutSavingToDB("userTid", had);
	}
};
const pickMove = async (tid: number): Promise<[string, unknown]> => {
	const mine = await roster(tid);
	const kind = Math.random();
	if (mine.length < 15 && (kind < 0.3 || mine.length < 14)) {
		const sign = await signing(tid);
		if (sign) {
			return ["sign", sign];
		}
	}
	if (kind < 0.5 && mine.length >= 14) {
		return ["release", { pids: [mine.at(-1)!.pid] }];
	}
	if (kind < 0.7) {
		return [
			"playingTime",
			{
				pid: oneOf(mine.slice(0, 8)).pid,
				ptModifier: oneOf([0, 0.75, 1, 1.25, 1.5]),
			},
		];
	}
	if (kind < 0.8) {
		const to = (tid + 1 + Math.floor(Math.random() * 29)) % 30;
		const theirs = await roster(to);
		return ["trade", { give: [mine[9]!.pid], get: [theirs[9]!.pid], to }];
	}
	return [
		"rosterOrder",
		{ pids: mine.map((p) => p.pid).sort(() => Math.random() - 0.5) },
	];
};

const sent: string[] = [];
const wakes: number[] = [];
let wokenAgain = 0;
let wakesFailed = 0;
const gm = async (tid: number) => {
	const phone = await device();
	const waiting: Promise<void>[] = [];
	for (let i = 0; i < Number(moves); i++) {
		await sleep((Math.random() * 2 * Number(seconds) * 1000) / Number(moves));
		const [name, param] = await alone(() => pickMove(tid));
		sent.push(await phone.order(code, tid, name, param));
		waiting.push(
			phone.wake(code).then(
				({ ms, tries }) => {
					wakes.push(ms);
					wokenAgain += tries - 1;
				},
				() => {
					wakesFailed += 1;
				},
			),
		);
	}
	await Promise.all(waiting);
};

const followed = follow();
await Promise.all(Array.from({ length: Number(gms) }, (_, i) => gm(i % 30)));

// (Read as the project's owner: the devices would follow theirs.)
const answered = async () => {
	const found: any[] = await asOwner.firestore(`${documents}:batchGet`, {
		body: {
			documents: sent.map((id) => `${documents}/leagues/${code}/orders/${id}`),
		},
	});
	return found.map(({ found: { fields } }) => ({
		ok: fields.answer.mapValue?.fields.ok.booleanValue as boolean | undefined,
		ms:
			Date.parse(fields.answeredAt?.timestampValue) -
			Date.parse(fields.at.timestampValue),
	}));
};
const till = Date.now() + ANSWERED_WITHIN_MS;
let answers = await answered();
while (answers.some(({ ok }) => ok === undefined) && Date.now() < till) {
	await sleep(2000);
	answers = await answered();
}
following = false;
await followed;

const spread = (times: number[]) => {
	const sorted = times
		.filter((ms) => Number.isFinite(ms))
		.sort((a, b) => a - b);
	return {
		half: sorted[Math.floor(sorted.length / 2)],
		most: sorted[Math.floor(sorted.length * 0.95)],
		slowest: sorted.at(-1),
	};
};
console.log(
	JSON.stringify({
		moves: sent.length,
		played: answers.filter(({ ok }) => ok).length,
		refused: answers.filter(({ ok }) => ok === false).length,
		unanswered: answers.filter(({ ok }) => ok === undefined).length,
		answeredInMs: spread(answers.map(({ ms }) => ms)),
		wakeMs: spread(wakes),
		wokenAgain,
		wakesFailed,
	}),
);
process.exit(0);
