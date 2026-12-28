import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import {
	askDiscord,
	type Board,
	channelPost,
	createDiscordPoster,
	DiscordError,
	discordMessages,
	type DiscordHook,
	type DiscordRequest,
	type DiscordRoom,
	parseDiscordHook,
	placesOf,
	type PostTeam,
	RESULTS,
	STANDINGS,
	tryDiscordLink,
} from "./discord.ts";
import type { ChannelPost, SyncNotification } from "./notifications.ts";

const teams = new Map<number, PostTeam>([
	[
		0,
		{
			region: "Boston",
			name: "Massacre",
			imgURL: "https://example.com/bos.png",
			colors: ["#0d435e", "#fff", "#000"],
		},
	],
	[
		1,
		{
			region: "Miami",
			name: "Cyclones",
			imgURL: "/img/logos-primary/MIA.svg",
			colors: ["#ff0000", "#fff", "#000"],
		},
	],
]);

const hook: DiscordHook = { id: "12", token: "ab-C_d" };

describe("the link", () => {
	test("as Discord copies it, and the ways it's written elsewhere", () => {
		for (const link of [
			"https://discord.com/api/webhooks/12/ab-C_d",
			" https://discord.com/api/webhooks/12/ab-C_d \n",
			"<https://discordapp.com/api/webhooks/12/ab-C_d/>",
			"https://ptb.discord.com/api/v10/webhooks/12/ab-C_d?wait=true",
		]) {
			assert.deepStrictEqual(parseDiscordHook(link), hook, link);
		}
		assert.deepStrictEqual(
			parseDiscordHook(
				"https://discord.com/api/webhooks/12/ab-C_d?thread_id=99",
			),
			{ ...hook, thread: "99" },
		);
	});

	test("nothing else is one", () => {
		for (const link of [
			"",
			"https://discord.gg/abcdef",
			"https://discord.com/channels/1/2",
			"https://discord.com.example.com/api/webhooks/12/ab",
			"http://discord.com/api/webhooks/12/ab",
			"https://discord.com/api/webhooks/12/ab/slack",
		]) {
			assert.strictEqual(parseDiscordHook(link), undefined, link);
		}
	});
});

describe("what goes where", () => {
	const forum: DiscordHook = { id: "1", token: "f" };
	const channel: DiscordHook = { id: "2", token: "c" };
	const threads = { p5: "55" };

	test("a message for some GMs only isn't posted unless it has its own words", () => {
		const base = { title: "T", body: "B" };
		assert.deepStrictEqual(channelPost({ ...base, targetTids: null }), base);
		assert.strictEqual(
			channelPost({ ...base, targetTids: null, post: false }),
			undefined,
		);
		assert.strictEqual(channelPost({ ...base, targetTids: [0] }), undefined);
		assert.deepStrictEqual(
			channelPost({ ...base, targetTids: [0], post: { title: "P" } }),
			{ title: "P" },
		);
	});

	test("everybody's, the teams' and the players' own", () => {
		const trade: ChannelPost = {
			title: "Boston gets a first",
			teams: [0, 1],
			players: [
				{ pid: 5, name: "A B" },
				{ pid: 6, name: "C D" },
			],
		};
		const both = { forum, channel, threads };
		assert.deepStrictEqual(placesOf(trade, both), [
			"channel",
			"results",
			"t0",
			"t1",
			"p5",
			"p6",
		]);
		assert.deepStrictEqual(placesOf(trade, { ...both, forum: undefined }), [
			"channel",
		]);
		assert.deepStrictEqual(
			placesOf(
				{
					title: "Released",
					feed: false,
					teams: [0],
					players: [
						{ pid: 5, name: "A B", onlyIfThere: true },
						{ pid: 6, name: "C D", onlyIfThere: true },
					],
				},
				both,
			),
			["t0", "p5"],
		);
		// Whose turn it is goes to that team's, and to a channel, which has no
		// other place for it.
		assert.deepStrictEqual(
			placesOf({ title: "Boston is up", feed: false, asks: [0] }, both),
			["channel", "t0"],
		);
	});
});

describe("messages", () => {
	test("the title is what a phone shows, the rest is in a card", () => {
		const messages = discordMessages(
			[
				{ title: "Tatum out 3 weeks", body: "Ankle.", team: 0 },
				{ title: "Celtics 110 vs. Lakers 86", body: "26-12", color: 1 },
				{ title: "Tatum retired." },
			],
			teams,
			RESULTS,
		);
		assert.deepStrictEqual(
			messages.map(({ content, embeds }) => ({ content, embeds })),
			[
				{
					content: "Tatum out 3 weeks",
					embeds: [
						{
							description: "Ankle.",
							color: 0x0d435e,
							author: {
								name: "Boston Massacre",
								icon_url: "https://example.com/bos.png",
							},
						},
					],
				},
				{
					content: "Celtics 110 vs. Lakers 86",
					embeds: [{ description: "26-12", color: 0xff0000 }],
				},
				{ content: "Tatum retired.", embeds: undefined },
			],
		);
		// (Discord draws no SVG, and a team's own post is about nobody else.)
		const cyclones = { title: "Out", body: "Knee.", team: 1 };
		const [elsewhere] = discordMessages([cyclones], teams, RESULTS);
		assert.deepStrictEqual(elsewhere!.embeds![0]!.author, {
			name: "Miami Cyclones",
		});
		const [own] = discordMessages([cyclones], teams, "t1");
		assert.strictEqual(own!.embeds![0]!.author, undefined);
	});

	test("picks in a row are one", () => {
		const pick = (n: number): ChannelPost => ({
			title: `Pick ${n}.`,
			several: "Draft picks",
			...(n === 3 ? { line: "Third." } : {}),
		});
		assert.strictEqual(
			discordMessages([pick(1)], teams, RESULTS)[0]!.content,
			"Pick 1.",
		);
		const messages = discordMessages(
			[pick(1), pick(2), pick(3), { title: "Boston gets a first" }],
			teams,
			RESULTS,
		);
		assert.deepStrictEqual(
			messages.map(({ content, embeds }) => [
				content,
				embeds?.[0]!.description,
			]),
			[
				["Draft picks\nPick 1.\nPick 2.\nThird.", undefined],
				["Boston gets a first", undefined],
			],
		);
	});

	test("a lot at once is a few messages, none bigger than Discord takes", () => {
		const messages = discordMessages(
			Array.from({ length: 23 }, (_, i) => ({
				title: `${i}`,
				body: "x".repeat(900),
			})),
			teams,
			RESULTS,
		);
		assert.strictEqual(messages.flatMap(({ embeds }) => embeds!).length, 23);
		assert.isAtMost(messages.length, 5);
		// One buzz, which says what it's about.
		assert.deepStrictEqual(
			messages.map(({ content, flags }) => content ?? flags),
			["0 and 22 more", ...messages.slice(1).map(() => 4096)],
		);
		for (const { embeds } of messages) {
			assert.isAtMost(embeds!.length, 10);
			assert.isAtMost(
				embeds!.reduce(
					(sum, e) => sum + e.title!.length + e.description!.length,
					0,
				),
				6000,
			);
		}
	});

	test("a GM is mentioned where it's asked of them", () => {
		const id = "123456789012345678";
		const known = new Map([...teams, [1, { ...teams.get(1)!, discordId: id }]]);
		const post = { title: "Miami is on the clock", asks: [0, 1] };
		for (const [place, isTheirs] of [
			["channel", true],
			["t1", true],
			["t0", false],
			[RESULTS, false],
		] as const) {
			const [message] = discordMessages([post], known, place);
			assert.strictEqual(message!.content!.endsWith(` <@${id}>`), isTheirs);
			assert.deepEqual(
				message!.allowed_mentions,
				isTheirs ? { parse: [], users: [id] } : { parse: [] },
			);
		}
	});

	test("a day's scores are in what a phone shows, as far as there's room", () => {
		const scores = (n: number) =>
			Array.from({ length: n }, (_, i) => `Celtics ${i} vs. Lakers 86`);
		const post = (n: number): ChannelPost => ({
			title: "2/16/28 scores",
			text: scores(n).join("\n"),
			body: "Best games:\nBOS Tatum 41 pts",
		});
		const [day] = discordMessages([post(3)], teams, RESULTS);
		assert.strictEqual(
			day!.content,
			["2/16/28 scores", ...scores(3)].join("\n"),
		);
		assert.strictEqual(day!.embeds![0]!.description, post(3).body);

		const [long] = discordMessages([post(120)], teams, RESULTS);
		assert.isAtMost(long!.content!.length, 2000);
		assert.strictEqual(
			`${long!.content}\n${long!.embeds![0]!.description}`,
			[`2/16/28 scores`, ...scores(120), post(120).body].join("\n"),
		);

		// In cards, it's all there too.
		const [cards] = discordMessages(
			Array.from({ length: 4 }, () => post(2)),
			teams,
			RESULTS,
		);
		assert.strictEqual(
			cards!.embeds![0]!.description,
			`${post(2).text}\n\n${post(2).body}`,
		);
	});

	test("nothing a phone would show as it is, unless Discord would read it", () => {
		for (const [title, content] of [
			["O'Neal_Jr (6-10) * | ~ 41 pts", undefined],
			["+3 [G] <3 & 10 < 12", undefined],
			["It starts <t:1798333200:F>", undefined],
			["a_b_c", String.raw`a\_b\_c`],
			["# Big", String.raw`\# Big`],
			["<@&12> <#3>", String.raw`\<@&12> \<#3>`],
		] as const) {
			const [message] = discordMessages([{ title }], teams, RESULTS);
			assert.strictEqual(message!.content, content ?? title);
		}
	});

	test("a name is only letters", () => {
		const [message] = discordMessages(
			[{ title: "*J_R* [Smith](x) <@1>", body: "@everyone" }],
			teams,
			RESULTS,
		);
		assert.strictEqual(message!.content, String.raw`\*J_R\* \[Smith](x) \<@1>`);
		assert.deepStrictEqual(message!.allowed_mentions, { parse: [] });
	});
});

// A Discord of one forum.
const makeDiscord = (forum = true) => {
	const posts = new Map<string, { name: string; messages: string[] }>();
	const log: string[] = [];
	const archived = new Set<string>();
	let nextId = 100;
	const say = ({ content, embeds }: DiscordRequest["message"] & object) =>
		content?.replaceAll("*", "") ?? embeds!.map(({ title }) => title).join(",");
	const ask = async (
		_hook: DiscordHook,
		{ method, message, thread, messageId }: DiscordRequest = {},
	) => {
		if (!forum && message?.thread_name !== undefined) {
			throw new DiscordError("", 400, 220003);
		}
		if (message?.thread_name !== undefined) {
			const id = String(nextId++);
			posts.set(id, { name: message.thread_name, messages: [say(message)] });
			log.push(`make ${message.thread_name}`);
			return { id, channel_id: id };
		}
		const there = posts.get(thread!);
		if (!there) {
			if (!forum) {
				log.push(`say ${say(message!)}`);
				return;
			}
			throw new DiscordError("", 404, 10003);
		}
		if (method === "PATCH") {
			if (archived.has(thread!)) {
				throw new DiscordError("", 400, 50083);
			}
			there.messages[0] = `${message!.embeds![0]!.description}`;
			log.push(`edit ${there.name}`);
		} else if (method === "DELETE") {
			there.messages.pop();
			assert.strictEqual(messageId, "nudge");
		} else {
			archived.delete(thread!);
			there.messages.push(say(message!));
			return { id: "nudge", channel_id: thread! };
		}
	};
	return { ask, posts, log, archived };
};

describe("setting it up", () => {
	const link = "https://discord.com/api/webhooks/12/ab-C_d";

	test("a forum's gets its Results post, any other channel a hello", async () => {
		const forum = makeDiscord();
		const { results } = await tryDiscordLink(link, "Our league", forum.ask);
		assert.strictEqual(forum.posts.get(results!)!.name, "Results");

		const channel = makeDiscord(false);
		assert.deepStrictEqual(
			await tryDiscordLink(link, "Our league", channel.ask),
			{ hook, results: undefined },
		);
		assert.lengthOf(channel.log, 1);
	});

	test("says what's wrong with a link", async () => {
		const why = async (text: string, error?: DiscordError) =>
			await tryDiscordLink(text, "Our league", async () => {
				throw error!;
			}).catch((error) => error.message);
		assert.match(
			await why("https://discord.gg/abc"),
			/Invalid Discord webhook/,
		);
		assert.match(
			await why(link, new DiscordError("", 404, 10015)),
			/doesn't know this webhook/,
		);
		assert.match(await why(link, new DiscordError("", 400, 40067)), /tag/);
	});
});

describe("sending", () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
	});

	const news = (
		title: string,
		post: Partial<ChannelPost> = {},
	): SyncNotification => ({
		title,
		body: "",
		targetTids: null,
		post: { title, ...post },
	});

	const setup = () => {
		const discord = makeDiscord();
		const made = { results: "1" } as Record<string, string>;
		discord.posts.set("1", { name: "Results", messages: [] });
		const state = {
			room: { forum: hook, channel: undefined, threads: made } as
				| DiscordRoom
				| undefined,
			league: 1,
			claim: undefined as undefined | "busy",
			board: "1-0",
			lost: 0,
			failed: [] as unknown[],
			isPast: false,
		};
		const poster = createDiscordPoster({
			league: () => state.league,
			room: () => state.room,
			teams: async () => teams,
			boards: async (): Promise<Record<string, Board | undefined>> => ({
				[STANDINGS]: {
					title: "Standings",
					tables: [{ title: "East", rows: state.board }],
				},
				playoffs: undefined,
			}),
			claimThread: async (place) =>
				state.claim ?? (made[place] ? { id: made[place] } : "mine"),
			putThread: async (place, id) => {
				made[place] = id;
			},
			dropThread: async (place) => {
				delete made[place];
			},
			lost: () => {
				state.lost += 1;
			},
			failed: (error) => {
				state.failed.push(error);
			},
			isPast: async () => state.isPast,
			ask: discord.ask,
		});
		const inPost = (name: string) =>
			[...discord.posts.values()].findLast((post) => post.name === name)
				?.messages;
		return { ...discord, poster, state, made, inPost };
	};
	const aWhile = () => vi.advanceTimersByTimeAsync(2_000);

	test("what goes out together is posted in order, and only what this device sent", async () => {
		const { poster, inPost } = setup();
		const [a, b, c] = ["a", "b", "c"].map((title) => poster.begin(news(title)));
		c!(true);
		await aWhile();
		assert.deepStrictEqual(inPost("Results"), [], "two are on their way");
		a!(true);
		b!(false);
		await aWhile();
		assert.deepStrictEqual(inPost("Results"), ["a", "c"]);
	});

	test("what has been overtaken by the time it's sent isn't", async () => {
		const { poster, state, inPost } = setup();
		const tell = (title: string, tid: number, away: number) => {
			poster.begin({
				...news(title, { teams: [1], feed: false }),
				turn: { tid, overall: 9, away },
			})(true);
		};
		const said = () =>
			inPost("Miami Cyclones")?.filter((title) => !/Follow/.test(title));
		tell("3 away", 1, 3);
		poster.begin(news("Trade", { teams: [1], feed: false }))(true);
		tell("Theirs", 0, 3);
		tell("On the clock", 1, 0);
		await aWhile();
		assert.deepStrictEqual(said(), ["Trade", "Theirs", "On the clock"]);

		// (Another device has told the rest.)
		state.isPast = true;
		tell("1 away", 1, 1);
		await aWhile();
		assert.strictEqual(said()!.length, 3);
	});

	test("a team's post is started with what it's for, a player's with his news", async () => {
		const { poster, inPost, log, state } = setup();
		const trade = news("Boston gets J. Doe", {
			teams: [0, 1],
			players: [{ pid: 9, name: "John Doe" }],
		});
		poster.begin(trade)(true);
		await aWhile();
		assert.deepStrictEqual(inPost("Results"), ["Boston gets J. Doe"]);
		const boston = inPost("Boston Massacre")!;
		assert.match(boston[0]!, /^Follow this post/);
		assert.deepStrictEqual(boston.slice(1), ["Boston gets J. Doe"]);
		assert.deepStrictEqual(inPost("John Doe"), ["Boston gets J. Doe"]);
		poster.begin(
			news("Doe out 2 weeks", {
				feed: false,
				players: [{ pid: 9, name: "John Doe" }],
			}),
		)(true);
		await aWhile();
		assert.deepStrictEqual(inPost("John Doe"), [
			"Boston gets J. Doe",
			"Doe out 2 weeks",
		]);
		assert.strictEqual(log.filter((x) => x === "make John Doe").length, 1);
		assert.deepStrictEqual(state.failed, []);
	});

	test("the standings are one message, changed when they change", async () => {
		const { poster, inPost, log, state, archived, made } = setup();
		const day = async () => {
			poster.begin(news("Scores"))(true);
			await aWhile();
		};
		await day();
		await day();
		assert.deepStrictEqual(log, ["make Standings"]);
		state.board = "2-0";
		await day();
		assert.match(inPost("Standings")![0]!, /2-0/);
		// Put away by Discord meanwhile.
		archived.add(made.standings!);
		state.board = "3-0";
		await day();
		assert.lengthOf(inPost("Standings")!, 1);
		assert.match(inPost("Standings")![0]!, /3-0/);
		assert.deepStrictEqual(log, [
			"make Standings",
			"edit Standings",
			"edit Standings",
		]);
	});

	test("a post somebody deleted is made again", async () => {
		const { poster, inPost, posts, state } = setup();
		posts.delete("1");
		poster.begin(news("a"))(true);
		await aWhile();
		assert.deepStrictEqual(inPost("Results")!.slice(1), ["a"]);
		assert.lengthOf(state.failed, 0);
	});

	test("while another device makes the post, the news waits for it", async () => {
		const { poster, inPost, state, made, posts } = setup();
		state.claim = "busy";
		poster.begin(news("a", { feed: false, teams: [0] }))(true);
		await aWhile();
		posts.set("7", { name: "Boston Massacre", messages: ["Follow"] });
		made.t0 = "7";
		await vi.advanceTimersByTimeAsync(6_000);
		assert.deepStrictEqual(inPost("Boston Massacre"), ["Follow", "a"]);
	});

	test("one that never gets through doesn't hold the others up", async () => {
		const { poster, inPost } = setup();
		const stuck = poster.begin(news("stuck"));
		poster.begin(news("a"))(true);
		await vi.advanceTimersByTimeAsync(10_000);
		assert.deepStrictEqual(inPost("Results"), ["a"]);
		stuck(true);
		await aWhile();
		assert.deepStrictEqual(inPost("Results"), ["a", "stuck"]);
	});

	test("news from before the room's links are read waits for them", async () => {
		const { poster, inPost, state } = setup();
		const { room } = state;
		state.room = undefined;
		poster.begin(news("a"))(true);
		await vi.advanceTimersByTimeAsync(5_000);
		state.room = room;
		await aWhile();
		assert.deepStrictEqual(inPost("Results"), ["a"]);
	});

	test("nowhere to post, and another league opened meanwhile", async () => {
		const { poster, inPost, state } = setup();
		const { room } = state;
		state.room = { ...room!, forum: undefined };
		poster.begin(news("a"))(true);
		await aWhile();
		state.room = room;
		poster.begin(news("b"))(true);
		state.league = 2;
		await aWhile();
		assert.deepStrictEqual(inPost("Results"), []);
	});

	const answers = (...responses: (Response | Error)[]) => {
		const fetch = vi.fn(async () => {
			const next = responses.shift()!;
			if (next instanceof Error) {
				throw next;
			}
			return next;
		});
		vi.stubGlobal("fetch", fetch);
		return fetch;
	};

	test("told to slow down, it waits that long and sends it again", async () => {
		const fetch = answers(
			new Response(null, { status: 429, headers: { "Retry-After": "3" } }),
			new Error("offline"),
			new Response(null, {
				status: 204,
				headers: {
					"X-RateLimit-Remaining": "0",
					"X-RateLimit-Reset-After": "4",
				},
			}),
			new Response(null, { status: 204 }),
		);
		const done = askDiscord(hook, { method: "POST" });
		await vi.advanceTimersByTimeAsync(2_900);
		assert.strictEqual(fetch.mock.calls.length, 1);
		await vi.advanceTimersByTimeAsync(10_000);
		await done;
		assert.strictEqual(fetch.mock.calls.length, 3);
		// The last of what it takes for now: the next waits its turn.
		vi.setSystemTime(Date.now() - 10_000);
		void askDiscord(hook, { method: "POST" });
		await vi.advanceTimersByTimeAsync(3_000);
		assert.strictEqual(fetch.mock.calls.length, 3);
		await vi.advanceTimersByTimeAsync(20_000);
		assert.strictEqual(fetch.mock.calls.length, 4);
	});

	test("a link Discord doesn't know is not tried again", async () => {
		const fetch = answers(
			new Response(JSON.stringify({ code: 10015 }), { status: 404 }),
		);
		const asked = askDiscord(hook).catch((error: unknown) => error);
		await vi.advanceTimersByTimeAsync(60_000);
		const error = await asked;
		assert.instanceOf(error, DiscordError);
		assert.strictEqual((error as DiscordError).code, 10015);
		assert.strictEqual(fetch.mock.calls.length, 1);
	});
});
