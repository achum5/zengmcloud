import { createDecipheriv, createECDH, hkdfSync } from "node:crypto";
import { afterEach, assert, beforeAll, beforeEach, test, vi } from "vitest";
import { PHASE } from "../src/common/constants.ts";
import { newRule } from "../src/common/scheduleTime.ts";
import { draft, league, phase, player } from "../src/worker/core/index.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import type { RoomAutoPlay } from "./autoPlay.ts";
import { openCopy, packCopy } from "./league.ts";
import {
	asOne,
	longText,
	type Notice,
	sendToPhones,
	splitForDiscord,
} from "./news.ts";
import {
	conditions,
	first,
	MemoryRoom,
	peopleOn,
	server,
	setUp,
	START,
} from "./testRoom.ts";

// WHO IS TOLD WHAT, as it gets to their phones and to Discord.

setUp();

const HOUR = 60 * 60_000;
const GMS = [0, 1, 2, 3];

// Phones, as the browsers' service has them.
const devices = GMS.map((tid) => {
	const ecdh = createECDH("prime256v1");
	return {
		ecdh,
		auth: Buffer.alloc(16, tid + 1),
		push: {
			endpoint: `https://fcm.googleapis.com/fcm/send/gm${tid}`,
			p256dh: ecdh.generateKeys("base64url"),
			auth: Buffer.alloc(16, tid + 1).toString("base64url"),
		},
	};
});
const open = (tid: number, body: Buffer) => {
	const { ecdh, auth } = devices[tid]!;
	const salt = body.subarray(0, 16);
	const theirs = body.subarray(21, 86);
	const secret = hkdfSync(
		"sha256",
		ecdh.computeSecret(theirs),
		auth,
		Buffer.concat([
			Buffer.from("WebPush: info\0"),
			ecdh.getPublicKey(),
			theirs,
		]),
		32,
	);
	const derive = (info: string, length: number) =>
		Buffer.from(
			hkdfSync("sha256", Buffer.from(secret), salt, `${info}\0`, length),
		);
	const decipher = createDecipheriv(
		"aes-128-gcm",
		derive("Content-Encoding: aes128gcm", 16),
		derive("Content-Encoding: nonce", 12),
	);
	const text = decipher.update(body.subarray(86, -16));
	return JSON.parse(text.subarray(0, -1).toString("utf8")).data;
};

let pushed: { tid: number; title: string; body: string; path?: string }[] = [];
let gone = new Set<number>();
let posted: { place: string; content?: string; embeds?: any[] }[] = [];
let isForum = true;
let hookGone = false;
beforeEach(() => {
	pushed = [];
	posted = [];
	gone = new Set();
	isForum = true;
	hookGone = false;
	let threads = 0;
	vi.stubGlobal("fetch", async (input: string, init: any) => {
		const url = new URL(input);
		const tid = /\/fcm\/send\/gm(\d+)$/.exec(url.pathname)?.[1];
		if (tid !== undefined) {
			if (gone.has(Number(tid))) {
				return new Response("", { status: 410 });
			}
			pushed.push({ tid: Number(tid), ...open(Number(tid), init.body) });
			return new Response("", { status: 201 });
		}
		assert.equal(url.host, "discord.com");
		if (hookGone) {
			return Response.json({ code: 10015 }, { status: 404 });
		}
		const message = JSON.parse(init.body);
		if (message.thread_name && !isForum) {
			return Response.json({ code: 220003 }, { status: 400 });
		}
		threads += message.thread_name ? 1 : 0;
		const place =
			message.thread_name ?? url.searchParams.get("thread_id") ?? "";
		posted.push({ place, ...message });
		return url.searchParams.has("wait")
			? Response.json({ id: `${threads}`, channel_id: `thread${threads}` })
			: new Response(null, { status: 204 });
	});
});
afterEach(() => {
	vi.unstubAllGlobals();
});
const toldTo = (tid: number) =>
	pushed.filter((push) => push.tid === tid).map(({ title }) => title);

let atLottery: Uint8Array;
let atReSigning: Uint8Array;
beforeAll(async () => {
	await openCopy(first);
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
	await phase.newPhase(PHASE.DRAFT_LOTTERY, conditions);
	await league.setGameAttributes({ userTids: GMS, spectator: false });
	atLottery = await packCopy(0);
	await phase.newPhase(PHASE.DRAFT, conditions);
	await phase.newPhase(PHASE.AFTER_DRAFT, conditions).catch(() => {});
	await league.setGameAttributes({ userTids: GMS, spectator: false });
	await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
	atReSigning = await packCopy(0);
}, 120_000);

const roomAt = async (
	copy: Uint8Array,
	autoPlay: Partial<RoomAutoPlay> = {},
) => {
	const room = new MemoryRoom();
	room.host.people = peopleOn(GMS);
	room.host.autoPlay = {
		enabled: true,
		rules: [{ ...newRule(), mode: "every", everyMinutes: 60 }],
		timeZone: "America/New_York",
		...autoPlay,
	};
	room.copies.set("first", copy);
	return room;
};
const asGm = (room: MemoryRoom, tid: number, name: string, param?: unknown) =>
	room.send({ name, param, uid: `gm${tid}` });
const phonesOn = (room: MemoryRoom, tids = GMS) =>
	tids.map((tid) => asGm(room, tid, "phone", devices[tid]!.push));

// Woken whenever it asked to be, up to then.
const wakeTill = async (host: ReturnType<typeof server>, till: number) => {
	for (;;) {
		const { nextAt } = await host.wake();
		if (nextAt! > till) {
			return;
		}
		vi.setSystemTime(nextAt!);
	}
};

test("a phone is told of what the league waits for, and before it goes on without its GM", async () => {
	const room = await roomAt(atReSigning);
	const sent = phonesOn(room);
	const host = server(room);
	await host.wake();
	assert(sent.every((id) => room.answer(id)!.ok));
	// (Nobody else sees where they are.)
	assert(!JSON.stringify([room.host, room.told]).includes("fcm.googleapis"));
	assert.equal(room.told.at(-1)!.server.pushKey!.length, 87);
	assert.deepEqual(
		pushed.map(({ tid, title, body, path }) => ({ tid, title, body, path })),
		GMS.map((tid) => ({
			tid,
			title: "Time to re-sign your players",
			body: "Ready up to start free agency. You have 24 hours.",
			path: "negotiation",
		})),
	);

	// Two of them ready up, and the others hear of it again two hours before.
	pushed = [];
	for (const tid of [0, 1]) {
		room.move(tid, "main.draftSetReady", { untilStep: 1 });
	}
	await wakeTill(host, START + 22 * HOUR - 1);
	assert.deepEqual(pushed, []);
	await wakeTill(host, START + 22 * HOUR);
	assert.equal(Date.now(), START + 22 * HOUR);
	assert.deepEqual(toldTo(0), []);
	assert.deepEqual(toldTo(2), ["2 hours left"]);
	assert.deepEqual(toldTo(3), ["2 hours left"]);

	// All but one.
	pushed = [];
	room.move(2, "main.draftSetReady", { untilStep: 1 });
	await host.wake();
	await host.wake();
	assert.deepEqual(
		pushed.map(({ tid, title }) => [tid, title]),
		[[3, "Everyone's ready but you"]],
	);

	// And the league goes on.
	pushed = [];
	await wakeTill(host, START + 24 * HOUR);
	for (const tid of GMS) {
		assert(toldTo(tid).at(-1)!.includes("Free agency has begun"), `${tid}`);
	}
}, 60_000);

test("a phone hears of its own team, and not of what its GM did", async () => {
	const room = await roomAt(first);
	phonesOn(room);
	const host = server(room);
	await host.wake();
	await openCopy(first);
	const [theirs] = await idb.cache.players.indexGetAll("playersByTid", 1);
	pushed = [];
	const mine = room.move(1, "main.releasePlayer", { pids: [theirs!.pid] });
	await host.wake();
	assert(room.answer(mine)!.ok);
	assert.deepEqual(pushed, []);

	// A day of games: each hears of its own game and nobody else's.
	vi.setSystemTime(START + HOUR);
	await host.wake();
	const teams = g.get("teamInfoCache");
	const season = g.get("season");
	const games = (await idb.cache.games.getAll()).filter(
		(game) => game.season === season,
	);
	assert(games.length > 0);
	for (const tid of GMS) {
		const played = games.find((game) => game.teams.some((t) => t.tid === tid));
		const scores = pushed.filter(
			(push) => push.tid === tid && / \d+ .* \d+/.test(push.title),
		);
		assert.equal(scores.length, played ? 1 : 0, `${tid}`);
		if (played) {
			assert(scores[0]!.title.includes(teams[tid]!.name), scores[0]!.title);
		}
	}
}, 60_000);

test("a GM hears who their board got them while they were away", async () => {
	const room = await roomAt(atReSigning);
	phonesOn(room);
	const host = server(room);
	await host.wake();
	await wakeTill(host, START + 24 * HOUR);
	assert.equal(g.get("phase"), PHASE.FREE_AGENCY);
	const wanted = [];
	for (const p of await idb.cache.players.indexGetAll("playersByTid", -1)) {
		const { willing, contractAmount } = await player.moodInfo(p, 1);
		if (willing && contractAmount <= g.get("minContract") * 1.01) {
			wanted.push(p);
		}
	}
	const [p] = wanted;
	room.move(1, "main.faBoardSet", [p!.pid]);
	await host.wake();
	pushed = [];
	await wakeTill(host, START + 48 * HOUR);
	const { tid } = (await idb.cache.players.get(p!.pid))!;
	assert.equal(tid, 1);
	assert(
		toldTo(1).some((title) => title.includes(`You signed ${p!.firstName}`)),
		toldTo(1).join(),
	);
	assert(!toldTo(2).some((title) => title.includes("You signed")));
}, 60_000);

test("news of games waits for a game watched on another of their devices, and nothing else does", async () => {
	const people = peopleOn(GMS);
	for (const { devices } of people.list) {
		devices[0]!.phone = true;
	}
	// (It takes no notifications.)
	people.list
		.find(({ team }) => team?.tid === 1)!
		.devices.push({ uid: "computer" });
	const inGame = new Set(["computer"]);
	const tell = (news: Notice[]) =>
		sendToPhones(people, news, {
			phones: async (uids) =>
				Object.fromEntries(
					uids.map((uid) => [
						uid,
						{
							push: devices.find((_, tid) => uid === `gm${tid}`)?.push,
							inGame: inGame.has(uid),
						},
					]),
				),
			ownerKey: "",
			site: "https://example.com",
			send: async ({ title }) => {
				told.push(title);
				return "sent";
			},
		});
	let told: string[] = [];
	const week: Notice = {
		title: "Your week: 3-1",
		body: "",
		targetTids: [1],
		gids: [7],
	};
	const { later } = await tell([
		week,
		{ title: "Trade offer", body: "", targetTids: [1] },
	]);
	assert.deepEqual(told, ["Trade offer"]);
	assert.deepEqual(
		later.map(({ title, uids }) => ({ title, uids })),
		[{ title: "Your week: 3-1", uids: ["gm1"] }],
	);

	// Everybody else hears at once.
	told = [];
	assert.deepEqual((await tell([{ ...week, targetTids: [2] }])).later, []);
	assert.deepEqual(told, ["Your week: 3-1"]);

	// And they do once the game is over.
	told = [];
	inGame.clear();
	assert.deepEqual((await tell(later)).later, []);
	assert.deepEqual(told, ["Your week: 3-1"]);
});

test("Discord waits for the game somebody is still watching, and has the others", async () => {
	const rows = [7, 8].map((gid) => ({ gids: [gid], text: `Score ${gid}` }));
	const scores: Notice = {
		title: "Scores",
		body: "",
		targetTids: [],
		gids: [7, 8],
		rows,
		post: { title: "Scores", text: "Score 7\nScore 8" },
	};
	const trade: Notice = { title: "Trade", body: "", targetTids: null };
	const split = (news: Notice[], gid?: number) =>
		splitForDiscord(peopleOn(GMS), news, async (uids) => ({
			[uids[0]!]: { inGame: gid !== undefined, gid },
		}));
	const texts = (news: readonly Notice[]) =>
		news.map(({ title, post }) => (post && post.text) || title);
	const { posts, later } = await split([scores, trade], 7);
	assert.deepEqual(texts(posts), ["Score 8", "Trade"]);
	assert.deepEqual(texts(later), ["Score 7"]);
	assert(later[0]!.notBefore! > Date.now());
	assert.deepEqual(texts((await split(later, 7)).later), ["Score 7"]);
	assert.deepEqual(texts((await split(later)).posts), ["Score 7"]);
});

test("one that is in the middle of a game hears later, and one that is gone never again", async () => {
	const room = await roomAt(atReSigning);
	room.inGame.add("gm1");
	gone.add(2);
	phonesOn(room);
	const host = server(room);
	await host.wake();
	assert.deepEqual(toldTo(0).length, 1);
	assert.deepEqual(toldTo(1), []);
	assert.equal(room.host.late!.length, 1);
	assert.isUndefined(room.pushes.gm2);
	const phones = () =>
		room.host.people!.list.flatMap(({ devices }) =>
			devices.flatMap(({ uid, phone }) => (phone ? uid : [])),
		);
	assert.deepEqual(phones(), ["gm0", "gm1", "gm3"]);

	// (A server started since does it too.)
	room.inGame.clear();
	vi.setSystemTime(room.wakeUps.at(-1)!);
	assert(Date.now() <= START + 10 * 60_000);
	await server(room).wake();
	assert.deepEqual(toldTo(1), ["Time to re-sign your players"]);
	assert.isUndefined(room.host.late);

	asGm(room, 1, "phone", null);
	await server(room).wake();
	assert.deepEqual(phones(), ["gm0", "gm3"]);
	assert.isUndefined(room.pushes.gm1);
	const bad = asGm(room, 1, "phone", {
		...devices[1]!.push,
		endpoint: "https://example.com/",
	});
	await server(room).wake();
	assert(!room.answer(bad)!.ok);
}, 60_000);

test("a trade offered is told to the other GM alone", async () => {
	const room = await roomAt(first);
	phonesOn(room);
	const host = server(room);
	await host.wake();
	pushed = [];
	await openCopy(first);
	const [a, b] = await Promise.all(
		[0, 1].map(
			async (tid) =>
				(await idb.cache.draftPicks.getAll()).find((dp) => dp.tid === tid)!
					.dpid,
		),
	);
	const side = (tid: number, dpid: number) => ({
		tid,
		pids: [],
		pidsExcluded: [],
		dpids: [dpid],
		dpidsExcluded: [],
	});
	const offer = room.move(0, "main.proposeTrade", false, undefined, {
		trade: [side(0, a!), side(1, b!)],
	});
	await host.wake();
	const said = room.answer(offer)!;
	assert(said.ok);
	assert.deepEqual(
		pushed.map(({ tid, title, path }) => [tid, title, path]),
		[
			[
				1,
				`${g.get("teamInfoCache")[0]!.region} offered you a trade`,
				"trade_proposals",
			],
		],
	);

	// Accepted: the one who offered it hears so, and nobody else.
	pushed = [];
	room.move(1, "main.proposeTrade", false, undefined, {
		trade: [side(1, b!), side(0, a!)],
	});
	await host.wake();
	assert.deepEqual(
		pushed.map(({ tid }) => tid),
		[0],
	);
	assert.include(pushed[0]!.body, "You get");
}, 60_000);

test("the league's Discord gets the news of all of it, and only its people's link", async () => {
	const room = await roomAt(first);
	const link = "https://discord.com/api/webhooks/123/secret-part";
	const wrong = room.ask("discord", "https://example.com/");
	const notTheirs = asGm(room, 0, "discord", link);
	const right = room.ask("discord", link);
	const host = server(room);
	await host.wake();
	await host.newsTold();
	assert(!room.answer(wrong)!.ok);
	assert(!room.answer(notTheirs)!.ok);
	assert(room.answer(right)!.ok, JSON.stringify(room.answer(right)));
	assert(!JSON.stringify([room.host, room.told]).includes("secret-part"));
	assert.include(room.told.at(-1)!.server.discord!.url, "/123/");
	// (A post for each team, and the standings.)
	assert.equal(
		new Set(posted.map(({ place }) => place)).size,
		30 + 2,
		JSON.stringify(posted.map(({ place }) => place)),
	);
	assert.equal(Object.keys(room.discordRoom!.threads).length, 32);

	posted = [];
	vi.setSystemTime(START + HOUR);
	await host.wake();
	await host.newsTold();
	const results = posted.filter(
		({ place }) => place === room.discordRoom!.threads.results,
	);
	assert(results.length > 0);
	assert(posted.length < 80, `${posted.length}`);
	assert.isEmpty(pushed);

	// Its link is taken away: everybody is told, and nothing more is sent.
	hookGone = true;
	vi.setSystemTime(START + 2 * HOUR);
	await host.wake();
	assert(await host.newsTold());
	await host.wake();
	assert(room.told.at(-1)!.server.discord!.lost);
	assert(!(await host.newsTold()));
	const off = room.ask("discord", null);
	await host.wake();
	assert(room.answer(off)!.ok);
	assert.isUndefined(room.discordRoom);
	assert.isUndefined(room.told.at(-1)!.server.discord);
}, 60_000);

test("much of it at once is one notification", () => {
	const notice = (title: string, body: string, more = {}): Notice => ({
		title,
		body,
		targetTids: [0],
		...more,
	});
	assert.deepEqual(asOne([notice("A", "one", { path: "a", tag: "t" })]), {
		title: "A",
		body: "one",
		path: "a",
		tag: "t",
	});
	assert.deepEqual(
		asOne([notice("A", "one"), notice("B", ""), notice("A", "two")]),
		{ title: "A · B", body: "one\ntwo", path: undefined },
	);
	assert.deepEqual(
		asOne(["A", "B", "C", "D"].map((title) => notice(title, "more"))),
		{ title: "D", body: "C\nB\nA", path: undefined },
	);
	const long = asOne([notice("A", "🏀".repeat(3000)), notice("B", "b")]);
	assert(Buffer.byteLength(JSON.stringify(long)) <= 3800);
	assert.equal(longText(24 * HOUR), "24 hours");
	assert.equal(longText(HOUR), "1 hour");
	assert.equal(longText(HOUR / 2), "30 minutes");
	assert.equal(longText(72 * HOUR), "3 days");
});

test("the lottery and the draft: when they are, and again an hour before", async () => {
	const room = await roomAt(atLottery);
	phonesOn(room);
	room.ask("discord", "https://discord.com/api/webhooks/123/secret-part");
	const host = server(room);
	await host.wake();
	const lottery = START + 25 * HOUR;
	assert.equal(toldTo(0).at(-1), "The draft lottery is next");
	assert.equal(
		pushed.at(-1)!.body,
		"It starts Saturday, December 26 at 8:00 PM EST.",
	);
	pushed = [];
	await wakeTill(host, lottery - HOUR - 1);
	assert.deepEqual(pushed, []);
	await wakeTill(host, lottery - HOUR);
	assert.deepEqual(toldTo(0), ["The draft lottery starts in 1 hour"]);

	// Everybody watches it drawn before they read how it went.
	pushed = [];
	posted = [];
	await wakeTill(host, lottery + 1000);
	assert(await idb.merged.draftLotteryResults.get(g.get("season")));
	assert.deepEqual(toldTo(0), ["The draft is next"]);
	const results = () => JSON.stringify(posted).includes("won the #1 pick!");
	assert(!results());
	await wakeTill(host, lottery + 5 * 60_000);
	await host.newsTold();
	assert(results());
	assert.match(JSON.stringify(posted), /It starts <t:\d+:F>/);

	// Moved: said again.
	pushed = [];
	room.call("main", "updateGameAttributesGodMode", {
		draftStartTime: "21:00 America/New_York",
	});
	await host.wake();
	assert.deepEqual(toldTo(0), ["The draft is next"]);
	assert.include(pushed.at(-1)!.body, "Sunday, December 27 at 9:00 PM EST.");
	const draftAt = lottery + 25 * HOUR;
	await wakeTill(host, draftAt - 1);
	pushed = [];
	await wakeTill(host, draftAt + 1000);
	assert.equal(g.get("phase"), PHASE.DRAFT);
	assert.include(toldTo(0).join(), "The draft has begun");

	// Whoever is on the clock hears it, and nobody hears a thing while it's
	// paused.
	const order = await draft.getOrder();
	const { tid } = order.find((dp) => GMS.includes(dp.tid))!;
	while ((await draft.getOrder())[0]!.tid !== tid) {
		const { nextAt } = await host.wake();
		vi.setSystemTime(nextAt!);
	}
	await host.wake();
	assert.include(toldTo(tid).join(), "on the clock");
	room.call("main", "draftPause", true);
	await host.wake();
	pushed = [];
	await wakeTill(host, Date.now() + 10 * HOUR);
	assert.deepEqual(pushed, []);
}, 60_000);

test("a GM hears that their pick is close, as they want to, and is mentioned in Discord", async () => {
	const room = await roomAt(atLottery);
	phonesOn(room);
	room.ask("discord", "https://discord.com/api/webhooks/123/secret-part");
	const discordId = "123456789012345678";
	const wrong = asGm(room, 0, "alerts", { picksAway: "all" });
	const right = GMS.map((tid) =>
		asGm(
			room,
			tid,
			"alerts",
			tid === 0 ? { picksAway: [5, 1, 77], discordId } : { picksAway: [] },
		),
	);
	const host = server(room);
	await host.wake();
	assert(!room.answer(wrong)!.ok);
	assert(right.every((id) => room.answer(id)!.ok));
	assert.deepEqual(room.shown!.teams[0]!.alerts, {
		picksAway: [5, 1],
		discordId,
	});

	await wakeTill(host, START + 25 * HOUR + 1000);
	for (;;) {
		const { nextAt } = await host.wake();
		if (
			g.get("phase") === PHASE.DRAFT &&
			(await draft.getOrder())[0]!.tid === 0
		) {
			break;
		}
		vi.setSystemTime(nextAt!);
	}
	await host.newsTold();
	// (So many are in front of it as the draft starts.)
	const { pick } = (await draft.getOrder())[0]!;
	const near = toldTo(0)
		.flatMap((title) => title.split(" · "))
		.filter((title) => /away|clock/.test(title));
	assert.deepEqual(near, [
		...(pick > 2 ? [`You're ${Math.min(pick - 1, 5)} picks away`] : []),
		...(pick > 1 ? ["You're 1 pick away"] : []),
		`You're on the clock at ${pick}`,
	]);
	assert(!GMS.slice(1).some((tid) => /away/.test(toldTo(tid).join())));
	const theirs = posted.filter(
		({ place, content }) =>
			place === room.discordRoom!.threads.t0 &&
			/away|clock/.test(content ?? ""),
	);
	assert.equal(theirs.length, near.length, JSON.stringify(theirs));
	for (const { content } of theirs) {
		assert(content!.endsWith(`<@${discordId}>`), content);
	}
	// (Everybody reads who is on the clock, and nobody is mentioned there.)
	const inResults = posted.filter(
		({ place }) => place === room.discordRoom!.threads.results,
	);
	assert(!JSON.stringify(inResults).includes(discordId));
}, 60_000);
