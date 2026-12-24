// node build/trial/draft.mjs CODE GMS GONE SECONDS [fantasy]: a draft with that
// many robot GMs, the last GONE of them never there again once they've joined,
// each pick having so many seconds. Half of them rank somebody on a board
// first. In the middle of it a mod pauses it, takes a pick back, picks for the
// team himself and goes on. Says how it went, and whose board wasn't gone by.
// (COMMISSIONER is its commissioner's key. The league is at its draft lottery,
// but for a fantasy draft.)

import "../shims.ts";
import "../../src/worker/index.ts";
import { PHASE, PHASE_TEXT, PLAYER } from "../../src/common/constants.ts";
import { newRule } from "../../src/common/scheduleTime.ts";
import type { ServerCall } from "../../src/common/leagueServer.ts";
import { draft } from "../../src/worker/core/index.ts";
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

const [code, ...more] = process.argv.slice(2) as [string, ...string[]];
const [gms, gone, seconds] = more.map(Number) as [number, number, number];
const isFantasy = more[3] === "fantasy";
takeOverHooks();

const sleep = (ms: number) =>
	new Promise((resolve) => {
		setTimeout(resolve, ms);
	});

const room = new GoogleRoom(google, code);
let now = await room.read();
let at = await openCopy(await room.fetchCopy(now.host.copy.path));
const catchUp = async () => {
	now = await room.read();
	while (at < now.version) {
		const version = (await room.fetchVersion(at + 1))!;
		at += 1;
		await applyVersion(at, version.action, version.serialized);
	}
};
await catchUp();

const refused = new Map<string, number>();
const call = async (
	{ who, key }: Somebody,
	what: Partial<ServerCall> & { name: string },
) => {
	const { why } = await answerTo(
		code,
		who,
		await who.call(
			code,
			{ type: "main", param: undefined, tid: 0, ...what },
			key!,
		),
	);
	if (why !== undefined) {
		refused.set(why, (refused.get(why) ?? 0) + 1);
	}
	return why;
};

const boss = await theCommissioner(code);
const mod = await newcomer(code, boss, "Mod", { level: "mod" });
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
console.log(`${gms} GMs in, ${gone} of them gone`);
const must = async (why: Promise<string | undefined>) => {
	const said = await why;
	if (said !== undefined) {
		throw new Error(said);
	}
};
await must(
	call(mod, {
		name: "updateGameAttributesGodMode",
		param: {
			draftStart: "manual",
			draftPickTime: [seconds / 60],
			draftClock: "",
			draftCpuSeconds: 1,
		},
	}),
);
await askFor(code, boss, "autoPlay", {
	enabled: true,
	rules: [{ ...newRule(), mode: "every", everyMinutes: 24 * 60 }],
	timeZone: "America/New_York",
});
if (isFantasy) {
	await must(
		call(boss, {
			name: "startFantasyDraft",
			param: Array.from({ length: 30 }, (_, tid) => tid),
		}),
	);
} else {
	await must(call(mod, { name: "draftLottery" }));
}
await catchUp();

// Everybody's board, before it starts.
const there = async () =>
	(await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED))
		.filter((p) => isFantasy || p.draft.year === g.get("season"))
		.sort((a, b) => b.valueFuzz - a.valueFuzz);
const boards = new Map<number, number[]>();
await Promise.all(
	people.map(async (gm, tid) => {
		if (tid % 2 === 0) {
			const pids = (await there())
				.slice(0, isFantasy ? 200 : 40)
				.sort(() => Math.random() - 0.5)
				.map(({ pid }) => pid);
			boards.set(tid, pids);
			await must(call(gm, { name: "draftBoardSet", param: pids, tid }));
		}
	}),
);
await must(
	call(
		mod,
		isFantasy
			? { name: "draftPause", param: false }
			: { type: "playMenu", name: "untilDraft" },
	),
);
const startedAt = Date.now();
await catchUp();
const isDrafting = () =>
	g.get("phase") === PHASE.DRAFT || g.get("phase") === PHASE.FANTASY_DRAFT;
const total = (await draft.getOrder()).length;
console.log(`${total} picks`);

const byHand = new Set<number>();
let steppedIn = false;
let last: number | undefined;
let left = total;
while (isDrafting() && Date.now() - startedAt < 40 * 60_000) {
	const order = await draft.getOrder();
	const [dp] = order;
	left = order.length;
	if (dp && dp.dpid !== last) {
		last = dp.dpid;
		if (!steppedIn && order.length < total * 0.7) {
			steppedIn = true;
			await must(call(mod, { name: "draftPause", param: true }));
			await sleep(2 * seconds * 1000);
			await must(call(mod, { name: "draftTakeBack" }));
			await catchUp();
			const [back] = await draft.getOrder();
			const [p] = await there();
			console.log(
				`Paused and taken back: ${back!.round}-${back!.pick}, ${order.length} left before and ${(await draft.getOrder()).length} after`,
			);
			byHand.add(back!.dpid);
			await must(
				call(mod, {
					name: "draftPickFor",
					param: { dpid: back!.dpid, pid: p!.pid },
				}),
			);
			await must(call(mod, { name: "draftPause", param: false }));
			last = undefined;
		} else if (dp.tid < gms - gone && Math.random() < 0.7) {
			const [p] = await there();
			byHand.add(dp.dpid);
			void call(people[dp.tid]!, {
				name: "draftUser",
				param: p!.pid,
				tid: dp.tid,
			});
		}
	}
	await sleep(300);
	await catchUp();
}
const minutes = (Date.now() - startedAt) / 60_000;
console.log(
	`${PHASE_TEXT[g.get("phase")]}, ${left} left when last seen, ${minutes.toFixed(1)} minutes on`,
);

// Whoever was gone and had a board got the first of it who was still there.
const picks = (
	isFantasy
		? await idb.cache.players.getAll()
		: await idb.cache.players.indexGetAll("playersByDraftYearRetiredYear", [
				[g.get("season")],
				[g.get("season"), Infinity],
			])
).filter((p) => p.draft.round > 0 && p.draft.pick > 0);
if (!isFantasy) {
	const order = picks.toSorted(
		(a, b) => a.draft.round - b.draft.round || a.draft.pick - b.draft.pick,
	);
	const taken = new Set<number>();
	const wrong: string[] = [];
	let byBoard = 0;
	for (const p of order) {
		const { tid, round, pick } = p.draft;
		const wanted = boards.get(tid)?.find((pid) => !taken.has(pid));
		if (tid >= gms - gone && wanted !== undefined) {
			byBoard += 1;
			if (wanted !== p.pid) {
				wrong.push(`${round}-${pick}`);
			}
		}
		taken.add(p.pid);
	}
	console.log(
		`${order.length} drafted, ${byBoard} by a board of somebody gone. Not by it: ${wrong.join(", ") || "none"}`,
	);
}
const { host } = await room.read();
console.log(
	`Away: ${host.people!.list.flatMap(({ away, team }) => (away ? team!.tid : [])).join(", ") || "nobody"}`,
);
console.log("Refused:", Object.fromEntries(refused));
process.exit(0);
