import { GAME_NAME } from "../../../common/constants.ts";
import type {
	ChannelPost,
	DraftTurn,
	SyncNotification,
} from "./notifications.ts";

// THE LEAGUE'S NEWS IN ITS OWN DISCORD. A channel's webhook is a link that
// whatever is sent to appears in the channel: no bot, no account and nothing
// for anybody to run. A GM pastes it on the Multiplayer page, the league's room
// holds it (roomDoor.ts), and whichever device sends a piece of news to the
// phones (engine.publishNotification) posts it in Discord too.
//
// In a forum, the league is a handful of posts: Results has everything,
// Standings and Playoffs are kept up to date, and every team, and every player
// there's news of, has one of its own. Whoever follows a post is notified of
// what's added to it, which is Discord's own doing. A normal channel gets
// everything.

export type DiscordHook = {
	id: string;
	token: string;
	// (A channel's thread, for a link that names one.)
	thread?: string;
};

export type DiscordRoom = {
	forum: DiscordHook | undefined;
	channel: DiscordHook | undefined;
	// The forum's posts there are, by place.
	threads: Readonly<Record<string, string>>;
};

const HOOK_LINK =
	/^https:\/\/(?:(?:ptb|canary)\.)?discord(?:app)?\.com\/api(?:\/v\d+)?\/webhooks\/(\d+)\/([\w-]+)\/?(?:\?(.*))?$/i;

export const parseDiscordHook = (link: string): DiscordHook | undefined => {
	const match = HOOK_LINK.exec(link.trim().replace(/^<(.*)>$/, "$1"));
	if (!match) {
		return;
	}
	const thread = new URLSearchParams(match[3]).get("thread_id");
	return {
		id: match[1]!,
		token: match[2]!,
		...(thread && /^\d+$/.test(thread) ? { thread } : {}),
	};
};

// --------------------------------------------------------------------- PLACES

export const CHANNEL = "channel";
export const RESULTS = "results";
export const STANDINGS = "standings";
export const PLAYOFFS = "playoffs";
export const teamPlaceId = (tid: number) => `t${tid}`;
export const playerPlaceId = (pid: number) => `p${pid}`;

// Where a post goes.
export const placesOf = (
	post: ChannelPost,
	{ forum, channel, threads }: DiscordRoom,
): string[] => {
	const feed = post.feed !== false;
	const tids = new Set([...(post.teams ?? []), ...(post.asks ?? [])]);
	return [
		...(channel && (feed || post.asks) ? [CHANNEL] : []),
		...(forum && feed ? [RESULTS] : []),
		...(forum ? [...tids].map(teamPlaceId) : []),
		...(forum
			? (post.players ?? []).flatMap(({ pid, onlyIfThere }) => {
					const place = playerPlaceId(pid);
					return onlyIfThere && threads[place] === undefined ? [] : place;
				})
			: []),
	];
};

// ------------------------------------------------------------------- MESSAGES

export type Embed = {
	title?: string;
	description?: string;
	color?: number;
	author?: { name: string; icon_url?: string };
};

export type DiscordMessage = {
	username: string;
	avatar_url?: string;
	content?: string;
	embeds?: Embed[];
	// Nobody is buzzed by a name that reads like a tag, only who is meant.
	allowed_mentions: { parse: []; users?: string[] };
	thread_name?: string;
	flags?: number;
};

export type PostTeam = {
	region: string;
	name: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors: [string, string, string];
	// Its GM's, who wants to be mentioned.
	discordId?: string;
};

// Discord's own limits.
const MAX_EMBEDS = 10;
const MAX_TITLE = 256;
const MAX_DESCRIPTION = 4096;
const MAX_CONTENT = 2000;
const MAX_MESSAGE = 6000;
// (Of a message, for the names of who's mentioned.)
const ROOM_FOR_MENTIONS = 200;
const MAX_THREAD_NAME = 100;
// Shown, but nobody's phone makes a sound.
const QUIETLY = 1 << 12;

// More than this waiting for one place are one message.
const ONE_BY_ONE = 3;

// (What a name has in it is its letters, not bold, a link or a tag. A moment,
// "<t:1798333200:F>", Discord shows on each reader's own clock.)
const plain = (text: string) =>
	text.replaceAll(/<t:\d+:[FRt]>|[*<[\\\]_`|~]/g, (found) =>
		found.length > 1 ? found : `\\${found}`,
	);

// The same for what a phone shows, which has Discord's marks and the backslashes
// that undo them as they are: only what Discord would really read as a mark
// gets one.
const said = (text: string) =>
	text
		.replaceAll(/([*_`|~])(?=.*\1)|(?<=([*_`|~]).*)\2/gs, String.raw`\$&`)
		.replaceAll(/<(?!t:\d+:[FRt]>)(?=[#/:@at]|https?:)/g, String.raw`\<`)
		.replaceAll(/\[(?=[^\]]*]\()/g, String.raw`\[`)
		.replaceAll(/^(?=(?:#{1,3}|-#|>{1,3}|[*+-]) )/gm, "\\");

const cut = (text: string, max: number) =>
	text.length <= max ? text : `${text.slice(0, max - 1)}…`;

const colorOf = (team: PostTeam | undefined) => {
	const hex = /^#([\da-f]{6})$/i.exec(team?.colors?.[0] ?? "")?.[1];
	return hex === undefined ? undefined : Number.parseInt(hex, 16);
};

// (Discord fetches a picture itself, from the web, and draws no SVG.)
const pictureOf = (team: PostTeam) => {
	const url = team.imgURLSmall ?? team.imgURL;
	return url && /^https?:\/\//.test(url) && !/\.svg(?:$|[#?])/i.test(url)
		? url
		: undefined;
};

export const newMessage = ({
	users,
	...message
}: Omit<DiscordMessage, "username" | "avatar_url" | "allowed_mentions"> & {
	users?: string[];
}): DiscordMessage => {
	const origin = globalThis.location?.origin ?? "";
	return {
		username: GAME_NAME,
		...(origin.startsWith("https:")
			? { avatar_url: `${origin}/ico/icon192.png` }
			: {}),
		...message,
		allowed_mentions: { parse: [], ...(users ? { users } : {}) },
	};
};

const joined = (a: string | undefined, b: string | undefined, between = "\n") =>
	[a, b].filter(Boolean).join(between);

const bold = (text: string) => `**${cut(plain(text), MAX_CONTENT - 100)}**`;

// The lines of a text that there's room for, and the others.
const linesThatFit = (text: string, max: number): [string, string] => {
	const lines = text.split("\n");
	let length = 0;
	let n = 0;
	while (n < lines.length && length + said(lines[n]!).length + 1 <= max) {
		length += said(lines[n]!).length + 1;
		n += 1;
	}
	return [lines.slice(0, n).join("\n"), lines.slice(n).join("\n").trim()];
};

// The GMs these ask something of, by name: each once, in their team's own post
// or, where there are none, in the channel.
const mentioning = (
	content: string,
	posts: readonly ChannelPost[],
	teams: ReadonlyMap<number, PostTeam>,
	place: string,
) => {
	const users = [
		...new Set(
			posts
				.flatMap(({ asks }) => asks ?? [])
				.filter((tid) => place === CHANNEL || place === teamPlaceId(tid))
				.flatMap((tid) => teams.get(tid)?.discordId ?? []),
		),
	];
	return users.length === 0
		? { content }
		: {
				content: [content, ...users.map((id) => `<@${id}>`)].join(" "),
				users,
			};
};

// What a post has besides its title.
const detailsOf = (
	{ body, team, color }: ChannelPost,
	teams: ReadonlyMap<number, PostTeam>,
	place: string,
): Embed | undefined => {
	const about =
		team === undefined || place === teamPlaceId(team)
			? undefined
			: teams.get(team);
	if (!body && !about) {
		return;
	}
	const icon = about && pictureOf(about);
	const shown = colorOf(teams.get(color ?? team ?? -1));
	return {
		...(body ? { description: cut(plain(body), MAX_DESCRIPTION) } : {}),
		...(shown === undefined ? {} : { color: shown }),
		...(about
			? {
					author: {
						name: cut(`${about.region} ${about.name}`, MAX_TITLE),
						...(icon ? { icon_url: icon } : {}),
					},
				}
			: {}),
	};
};

// Moves of a kind, one after the other, as one post.
const together = (posts: readonly ChannelPost[]) => {
	const lineOf = ({ title, line }: ChannelPost) => line ?? title;
	const out: ChannelPost[] = [];
	for (const post of posts) {
		const last = out.at(-1);
		const line = last && `${lineOf(last)}\n${lineOf(post)}`;
		if (
			line !== undefined &&
			post.several !== undefined &&
			last?.several === post.several &&
			plain(line).length <= MAX_DESCRIPTION
		) {
			out[out.length - 1] = {
				title: post.several,
				several: post.several,
				line,
				// (Of one team, still its own.)
				...(last.color === post.color ? { color: post.color } : {}),
			};
		} else {
			out.push(post);
		}
	}
	// (Told as one, their lines are what it says.)
	return out.map((post) =>
		post.title === post.several ? { ...post, text: post.line } : post,
	);
};

// What has been overtaken while it waited isn't sent: a team that was three
// picks away and is on the clock by now is on the clock.
export const notOvertaken = <T>(
	all: readonly T[],
	keyOf: (one: T) => string | undefined,
) => {
	const last = new Map(all.map((one) => [keyOf(one), one]));
	return all.filter((one) => {
		const key = keyOf(one);
		return key === undefined || last.get(key) === one;
	});
};

// News as the messages it goes to a place in. The title is the message itself,
// with its text under it, which is what a phone shows of it (as it's written,
// so nothing in it is bold), and the rest a card. A lot at once is all in
// cards, as few messages as it fits in, and one buzz.
export const discordMessages = (
	news: readonly ChannelPost[],
	teams: ReadonlyMap<number, PostTeam>,
	place: string,
): DiscordMessage[] => {
	const posts = together(news);
	if (posts.length <= ONE_BY_ONE) {
		return posts.map((post) => {
			const title = cut(said(post.title), MAX_TITLE);
			const [text, more] = linesThatFit(
				post.text ?? "",
				MAX_CONTENT - MAX_TITLE - ROOM_FOR_MENTIONS,
			);
			const details = detailsOf(
				{ ...post, body: joined(more, post.body) },
				teams,
				place,
			);
			return newMessage({
				...mentioning(joined(title, said(text)), [post], teams, place),
				...(details ? { embeds: [details] } : {}),
			});
		});
	}

	const messages: DiscordMessage[] = [];
	let embeds: Embed[] = [];
	let length = 0;
	const close = () => {
		if (embeds.length > 0) {
			messages.push(
				newMessage(
					messages.length === 0
						? {
								...mentioning(
									`${cut(said(posts[0]!.title), MAX_TITLE)} and ${posts.length - 1} more`,
									posts,
									teams,
									place,
								),
								embeds,
							}
						: { embeds, flags: QUIETLY },
				),
			);
		}
		embeds = [];
		length = 0;
	};
	for (const post of posts) {
		const embed: Embed = {
			title: cut(plain(post.title), MAX_TITLE),
			...detailsOf(
				{ ...post, body: joined(post.text, post.body, "\n\n") },
				teams,
				place,
			),
		};
		const size =
			embed.title!.length +
			(embed.description?.length ?? 0) +
			(embed.author?.name.length ?? 0);
		if (embeds.length === MAX_EMBEDS || length + size > MAX_MESSAGE) {
			close();
		}
		embeds.push(embed);
		length += size;
	}
	close();
	return messages;
};

export const channelPost = ({
	title,
	body,
	targetTids,
	post,
	turn,
}: SyncNotification): ChannelPost | undefined =>
	post === undefined
		? targetTids === null
			? { title, body }
			: undefined
		: post && turn
			? { ...post, turn }
			: post || undefined;

// A table in letters of one width, kept up to date in a post of its own.
export type Board = {
	title: string;
	tables: { title: string; rows: string }[];
};

const boardMessage = ({ title, tables }: Board) =>
	newMessage({
		content: bold(title),
		embeds: tables.slice(0, MAX_EMBEDS).map((table) => ({
			title: cut(plain(table.title), MAX_TITLE),
			description: `\`\`\`\n${cut(table.rows.replaceAll("`", "'"), MAX_DESCRIPTION - 10)}\n\`\`\``,
		})),
	});

// ------------------------------------------------------------------- REQUESTS

export class DiscordError extends Error {
	readonly code: number | undefined;
	readonly status: number | undefined;

	constructor(message: string, status?: number, code?: number) {
		super(message);
		this.status = status;
		this.code = code;
	}
}

// Its own names for what went wrong.
const UNKNOWN_CHANNEL = 10003;
const UNKNOWN_MESSAGE = 10008;
const TAG_NEEDED = 40067;
const ARCHIVED = 50083;
const NOT_A_FORUM = 220003;

const is = (error: unknown, ...codes: number[]) =>
	error instanceof DiscordError &&
	error.code !== undefined &&
	codes.includes(error.code);

// The link is no webhook's (any more).
const isUnknownHook = (error: unknown) =>
	error instanceof DiscordError &&
	(error.status === 401 ||
		(error.status === 404 && !is(error, UNKNOWN_CHANNEL, UNKNOWN_MESSAGE)));

export type DiscordRequest = {
	method?: "GET" | "POST" | "PATCH" | "DELETE";
	message?: DiscordMessage;
	messageId?: string;
	thread?: string;
	// What it made is to come back.
	wait?: boolean;
};

type Made = { id: string; channel_id: string };

const TRIES = 5;

const sleep = (ms: number) =>
	new Promise((resolve) => {
		setTimeout(resolve, ms);
	});

const seconds = (response: Response, header: string) => {
	const value = Number.parseFloat(response.headers.get(header) ?? "");
	return Number.isNaN(value) ? undefined : value * 1_000;
};

// (Every request of this device's is one after the other: a webhook takes only
// so many in a while, and says when it takes the next.)
let notBefore = 0;

export const askDiscord = async (
	{ id, token, thread: ownThread }: DiscordHook,
	{ method = "GET", message, messageId, thread, wait }: DiscordRequest = {},
): Promise<Made | undefined> => {
	const query = new URLSearchParams();
	const inThread = thread ?? ownThread;
	if (inThread !== undefined) {
		query.set("thread_id", inThread);
	}
	if (wait) {
		query.set("wait", "true");
	}
	const url = `https://discord.com/api/webhooks/${id}/${token}${
		messageId === undefined ? "" : `/messages/${messageId}`
	}${String(query) === "" ? "" : `?${query}`}`;

	for (let i = 1; ; i++) {
		await sleep(Math.max(0, notBefore - Date.now()));
		let response;
		try {
			response = await fetch(url, {
				method,
				...(message
					? {
							headers: { "Content-Type": "application/json" },
							body: JSON.stringify(message),
						}
					: {}),
			});
		} catch {
			if (i >= TRIES) {
				throw new DiscordError("Couldn't reach Discord.");
			}
			await sleep(1_000 * i);
			continue;
		}
		const { ok, status } = response;
		if (response.headers.get("X-RateLimit-Remaining") === "0") {
			notBefore =
				Date.now() + (seconds(response, "X-RateLimit-Reset-After") ?? 0);
		}
		if (ok) {
			return status === 204 ? undefined : await response.json();
		}
		if ((status === 429 || status >= 500) && i < TRIES) {
			await sleep((seconds(response, "Retry-After") ?? 1_000 * i) + 100);
			continue;
		}
		const code = await response.json().then(
			(body) => body?.code,
			() => undefined,
		);
		throw new DiscordError(
			`Discord answered with error ${code ?? status}.`,
			status,
			code,
		);
	}
};

// -------------------------------------------------------------- SETTING IT UP

const resultsIntro = () =>
	newMessage({
		content:
			"The league's news gets posted here: scores, trades, signings, injuries, and draft picks.",
	});

const nameOf = (text: string) => cut(text, MAX_THREAD_NAME);

// A link as somebody pasted it, tried out: a forum's gets its Results post,
// any other channel a first message.
export const tryDiscordLink = async (
	link: string,
	leagueName: string,
	ask: typeof askDiscord = askDiscord,
): Promise<{ hook: DiscordHook; results: string | undefined }> => {
	const hook = parseDiscordHook(link);
	if (!hook) {
		throw new DiscordError("Invalid Discord webhook URL.");
	}
	try {
		if (hook.thread === undefined) {
			try {
				const made = await ask(hook, {
					method: "POST",
					wait: true,
					message: {
						...resultsIntro(),
						thread_name: "Results",
						flags: QUIETLY,
					},
				});
				return { hook, results: made!.channel_id };
			} catch (error) {
				if (!is(error, NOT_A_FORUM)) {
					throw error;
				}
			}
		}
		await ask(hook, {
			method: "POST",
			message: newMessage({
				content: `${said(leagueName)}\nThe league's news gets posted here from now on.`,
			}),
		});
		return { hook, results: undefined };
	} catch (error) {
		if (isUnknownHook(error)) {
			throw new DiscordError("Discord doesn't know this webhook.");
		}
		if (is(error, TAG_NEEDED)) {
			throw new DiscordError(
				'Your forum wants a tag on every post. In Edit Channel, turn off "Require people to select tags when posting", and try again.',
			);
		}
		throw error;
	}
};

// -------------------------------------------------------------------- SENDING

// What goes out together is posted together: this long with nothing new, or
// with something still on its way to the room.
const QUIET_MS = 600;
const LONGEST_MS = 6_000;
// The room's links are read as the device connects, a moment after the first
// news can go out.
const UNREAD_MS = 60_000;
// Another device is making the forum post this news goes in.
const BUSY_MS = 5_000;
// The most kept for a place that Discord is slower than.
const MOST_WAITING = 40;

export const createDiscordPoster = ({
	league,
	room,
	teams,
	boards,
	claimThread,
	putThread,
	dropThread,
	lost,
	failed,
	isPast,
	ask = askDiscord,
}: {
	// Which league is open: news of one never goes to another's Discord.
	league: () => number;
	// Undefined: not read yet.
	room: () => DiscordRoom | undefined;
	teams: () => Promise<ReadonlyMap<number, PostTeam>>;
	boards: () => Promise<Record<string, Board | undefined>>;
	// A forum post is made once for the league, by one device: the one there
	// is, "mine" to make, or "busy" being made by another.
	claimThread: (place: string) => Promise<{ id: string } | "mine" | "busy">;
	putThread: (place: string, id: string) => Promise<void>;
	// Gone from the forum.
	dropThread: (place: string) => Promise<void>;
	// Discord doesn't know the link any more.
	lost: (hook: DiscordHook) => void;
	failed: (error: unknown) => void;
	// Whether the draft has gone on past it (newsNotices.ts), as another device
	// has told by now.
	isPast?: (turn: DraftTurn) => Promise<boolean>;
	ask?: typeof askDiscord;
}) => {
	type Item = { post: ChannelPost; league: number; at: number; sent: boolean };
	let items: Item[] = [];
	let timer: ReturnType<typeof setTimeout> | undefined;

	// What's to be sent, by place.
	let outbox = new Map<string, ChannelPost[]>();
	let outboxLeague: number | undefined;
	let boardsDue = false;
	const boardsSent = new Map<string, string>();
	let running: Promise<void> | undefined;

	const arm = () => {
		clearTimeout(timer);
		timer = items.length > 0 ? setTimeout(flush, QUIET_MS) : undefined;
	};

	const add = (place: string, posts: readonly ChannelPost[]) => {
		outbox.set(
			place,
			together(
				notOvertaken([...(outbox.get(place) ?? []), ...posts], ({ turn }) =>
					turn ? String(turn.tid) : undefined,
				),
			).slice(-MOST_WAITING),
		);
	};

	const forLeague = () => {
		const now = league();
		if (outboxLeague !== now) {
			outboxLeague = now;
			outbox = new Map();
			boardsDue = false;
			boardsSent.clear();
		}
	};

	const flush = () => {
		const now = Date.now();
		forLeague();
		items = items.filter((item) => item.league === outboxLeague);
		const there = room();
		if (!there) {
			items = items.filter(({ at }) => now - at < UNREAD_MS);
			arm();
			return;
		}
		if (!there.forum && !there.channel) {
			items = [];
			return;
		}
		if (items.some(({ at, sent }) => !sent && now - at < LONGEST_MS)) {
			arm();
			return;
		}
		// (Still on its way after that: it goes with the next ones.)
		const ready = items.filter(({ sent }) => sent);
		items = items.filter(({ sent }) => !sent);
		for (const { post } of ready) {
			for (const place of placesOf(post, there)) {
				add(place, [post]);
			}
		}
		if (ready.length > 0) {
			boardsDue = true;
			void run();
		}
	};

	// What everybody reads first, then who the league waits for, then the teams.
	const rank = (place: string, posts: readonly ChannelPost[]) =>
		place === CHANNEL || place === RESULTS
			? 0
			: posts.some(({ asks }) => asks)
				? 1
				: place.startsWith("t")
					? 2
					: 3;
	const next = () => [...outbox].sort((a, b) => rank(...a) - rank(...b)).at(0);

	const startOf = async (
		place: string,
		posts: readonly ChannelPost[],
	): Promise<{ name: string; message?: DiscordMessage } | undefined> => {
		if (place === RESULTS) {
			return { name: "Results", message: resultsIntro() };
		}
		const id = Number(place.slice(1));
		if (place.startsWith("t")) {
			const t = (await teams()).get(id);
			return (
				t && {
					name: nameOf(`${t.region} ${t.name}`),
					message: newMessage({
						content: `Follow this post to get notified about the ${plain(`${t.region} ${t.name}`)}: scores, trades, signings, and injuries.`,
					}),
				}
			);
		}
		const p = posts
			.flatMap(({ players }) => players ?? [])
			.find(({ pid }) => pid === id);
		return p && { name: nameOf(p.name) };
	};

	// The forum post for a place, made if there's none, with the first of its
	// news in it where it has nothing else to say.
	const threadFor = async (
		forum: DiscordHook,
		place: string,
		start: { name: string; message: DiscordMessage },
	) => {
		const there = room()?.threads[place];
		if (there !== undefined) {
			return { id: there, started: false };
		}
		const claim = await claimThread(place);
		if (claim === "busy") {
			return;
		}
		if (claim !== "mine") {
			return { id: claim.id, started: false };
		}
		const made = await ask(forum, {
			method: "POST",
			wait: true,
			message: {
				...start.message,
				thread_name: start.name,
				flags: QUIETLY,
			},
		});
		const id = made!.channel_id;
		await putThread(place, id);
		return { id, started: true };
	};

	const stillTrue = async (posts: readonly ChannelPost[]) => {
		const out: ChannelPost[] = [];
		for (const post of posts) {
			if (!post.turn || !(await isPast?.(post.turn).catch(() => false))) {
				out.push(post);
			}
		}
		return out;
	};

	const deliver = async (place: string, all: readonly ChannelPost[]) => {
		const posts = await stillTrue(all);
		if (all.length > 0 && posts.length === 0) {
			return;
		}
		const { forum, channel } = room() ?? {};
		const messages = discordMessages(posts, await teams(), place);
		if (place === CHANNEL) {
			for (const message of channel ? messages : []) {
				await ask(channel!, { method: "POST", message });
			}
			return;
		}
		const start = forum && (await startOf(place, posts));
		const first = start?.message ?? messages[0];
		if (!forum || !start || !first) {
			return;
		}
		const thread = await threadFor(forum, place, {
			name: start.name,
			message: first,
		});
		if (!thread) {
			const at = league();
			setTimeout(() => {
				if (league() === at) {
					add(place, posts);
					void run();
				}
			}, BUSY_MS);
			return;
		}
		if (thread.started && !start.message) {
			messages.shift();
		}
		for (const message of messages) {
			await ask(forum, { method: "POST", message, thread: thread.id });
		}
	};

	const keepBoards = async () => {
		const forum = room()?.forum;
		if (!forum) {
			return;
		}
		for (const [place, board] of Object.entries(await boards())) {
			const json = JSON.stringify(board);
			if (!board || boardsSent.get(place) === json) {
				continue;
			}
			const message = boardMessage(board);
			const thread = await threadFor(forum, place, {
				name: place === STANDINGS ? "Standings" : "Playoffs",
				message,
			});
			if (!thread) {
				continue;
			}
			if (!thread.started) {
				const { username: _, avatar_url: __, ...changes } = message;
				const edit = () =>
					ask(forum, {
						method: "PATCH",
						message: changes as DiscordMessage,
						thread: thread.id,
						messageId: thread.id,
					});
				try {
					await edit();
				} catch (error) {
					if (is(error, UNKNOWN_MESSAGE, UNKNOWN_CHANNEL)) {
						// (Deleted there: made again the next time.)
						await dropThread(place);
						continue;
					}
					if (!is(error, ARCHIVED)) {
						throw error;
					}
					// (Put away by Discord after some quiet days. A message brings it
					// back, and isn't needed after.)
					const nudge = await ask(forum, {
						method: "POST",
						wait: true,
						thread: thread.id,
						message: newMessage({ content: "…", flags: QUIETLY }),
					});
					await ask(forum, {
						method: "DELETE",
						thread: thread.id,
						messageId: nudge!.id,
					});
					await edit();
				}
			}
			boardsSent.set(place, json);
		}
	};

	const sendAll = async () => {
		let at = league();
		// (Once each: a forum post somebody deleted is made again.)
		const remade = new Set<string>();
		// Whether it's worth sending again.
		const onError = async (error: unknown, place?: string) => {
			const { forum, channel } = room() ?? {};
			const hook = place === CHANNEL ? channel : forum;
			if (hook && isUnknownHook(error)) {
				outbox.clear();
				boardsDue = false;
				lost(hook);
			} else if (
				place !== undefined &&
				place !== CHANNEL &&
				is(error, UNKNOWN_CHANNEL) &&
				!remade.has(place)
			) {
				remade.add(place);
				await dropThread(place);
				return true;
			}
			failed(error);
			return false;
		};
		try {
			for (;;) {
				if (league() !== at) {
					at = league();
					forLeague();
				}
				const job = next();
				if (job) {
					const [place, posts] = job;
					outbox.delete(place);
					try {
						await deliver(place, posts);
					} catch (error) {
						if (await onError(error, place).catch(() => false)) {
							add(place, posts);
						}
					}
				} else if (boardsDue) {
					boardsDue = false;
					try {
						await keepBoards();
					} catch (error) {
						await onError(error);
					}
				} else {
					return;
				}
			}
		} finally {
			running = undefined;
		}
	};
	const run = () => {
		running ??= Promise.resolve().then(sendAll);
		return running;
	};

	return {
		// News on its way to the room, in the order it happened. What comes back
		// is told whether this device was the one to send it.
		begin: (notification: SyncNotification) => {
			const post = channelPost(notification);
			if (!post) {
				return () => {};
			}
			const item: Item = {
				post,
				league: league(),
				at: Date.now(),
				sent: false,
			};
			items.push(item);
			return (sent: boolean) => {
				if (sent) {
					item.sent = true;
				} else {
					items = items.filter((other) => other !== item);
				}
				arm();
			};
		},

		// A new forum's posts, before there's any news for them.
		openForum: (tids: readonly number[]) => {
			forLeague();
			for (const tid of tids) {
				add(teamPlaceId(tid), []);
			}
			boardsDue = true;
			return run();
		},

		// News there already is all of, from the one place it comes from (the
		// league's own server): done once it's posted.
		post: (news: readonly SyncNotification[]) => {
			forLeague();
			const there = room();
			for (const notification of there ? news : []) {
				const post = channelPost(notification);
				for (const place of post ? placesOf(post, there!) : []) {
					add(place, [post!]);
				}
			}
			boardsDue = true;
			return run();
		},
	};
};
