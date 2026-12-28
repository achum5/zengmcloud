// WHAT THE LEAGUE'S PEOPLE ARE TOLD while the game is closed, by the server:
// a GM's phone gets what is about their own team and what the league waits for
// them to do, and the league's Discord everything. With 30 GMs, a phone told
// of everybody's moves would soon be told of nothing.
//
// The news itself is what a device would send (worker/core/sync/
// notifications.ts), made as it's played (league.ts) and sent once that is
// saved. Nothing is sent twice for it; what a server goes down in the middle of
// sending isn't sent at all.

import { isGm } from "../src/common/leaguePeople.ts";
import type { PhonePush } from "../src/common/leagueServer.ts";
import { PHASE } from "../src/common/constants.ts";
import { parseDraftTime } from "../src/common/draftTimes.ts";
import { isSchoolTid } from "../src/common/college.ts";
import { waitedForTids } from "../src/worker/core/sync/absentGms.ts";
import {
	channelPost,
	createDiscordPoster,
	DiscordError,
	askDiscord,
	notOvertaken,
	RESULTS,
	tryDiscordLink,
	type Board,
	type DiscordRoom,
	type PostTeam,
} from "../src/worker/core/sync/discord.ts";
import {
	readyTeamTids,
	stepInFront,
} from "../src/worker/core/sync/draftReady.ts";
import { draftStartsBy } from "../src/worker/core/sync/draftNight.ts";
import { splitPost } from "../src/worker/core/sync/gameRows.ts";
import { alertsOf } from "../src/worker/core/sync/gmAlerts.ts";
import { leagueBoards } from "../src/worker/core/sync/leaguePosts.ts";
import { isTurnPast } from "../src/worker/core/sync/newsNotices.ts";
import type { SyncNotification } from "../src/worker/core/sync/notifications.ts";
import type { DraftReadyEntry } from "../src/worker/core/sync/types.ts";
import { getClockDay } from "../src/worker/core/game/clockDay.ts";
import { FREE_AGENCY_DAYS } from "../src/worker/core/phase/newPhaseResignPlayers.ts";
import getSchedule from "../src/worker/core/season/getSchedule.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import type { Look } from "./autoPlay.ts";
import type { People } from "./people.ts";
import { LONGEST_PUSH, sendPush, type Push } from "./push.ts";

export type Notice = SyncNotification & {
	// Whoever did it, who knows.
	by?: string;
	// Asks something of the team's GM: nobody else's business, and none once
	// it's over.
	till?: number | null;
	// On a phone, in the place of the last one with the same.
	tag?: string;
	// Kept back from these devices, and only for them.
	uids?: string[];
};

const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;

// ---------------------------------------------------------------- WHAT WAITS

// News of a game that is still being shown waits for its end, and so does
// what a phone in the middle of one is not to spoil.
export const splitNews = (news: readonly Notice[], now: number) => {
	const { late = [], due = [] } = Object.groupBy(news, ({ notBefore }) =>
		notBefore !== undefined && notBefore > now ? "late" : "due",
	);
	return { late, due };
};

// (A room can only keep so much, and there's no news in what is this old.)
const MOST_LATE = 150;
const STALE_MS = 12 * HOUR_MS;
export const withLate = (
	before: readonly Notice[] = [],
	late: readonly Notice[],
) => {
	const all = [...before, ...late]
		.filter(({ notBefore }) => notBefore! > Date.now() - STALE_MS)
		.slice(-MOST_LATE);
	return all.length > 0 ? all : undefined;
};

// When some of it is due. (Every few minutes at the most: each is a wake-up.)
const TOGETHER_MS = 5 * MINUTE_MS;
export const nextLate = (late: readonly Notice[] = []) =>
	late.length > 0
		? Math.ceil(
				Math.min(...late.map(({ notBefore }) => notBefore!)) / TOGETHER_MS,
			) * TOGETHER_MS
		: undefined;

// -------------------------------------------------------------------- PHONES

// What is known of a device: what its notifications go by, and whether it's in
// the middle of a game right now, and which.
export type Phone = { push?: PhonePush; inGame: boolean; gid?: number };

const MOST_TOGETHER = 8;
const IN_FULL = 3;
const LONGEST_TITLE = 80;
const LONGEST_BODY = 1500;
const clip = (text: string, most: number) =>
	text.length > most ? `${text.slice(0, most - 1)}…` : text;

const tagOf = ({ tag, turn }: Notice) => (turn ? `turn:${turn.tid}` : tag);

// What the league has gone on past since is no news.
export const stillNews = async (news: readonly Notice[]) => {
	const out: Notice[] = [];
	for (const notice of news) {
		if (!notice.turn || !(await isTurnPast(notice.turn))) {
			out.push(notice);
		}
	}
	return out;
};

// Whatever there is for one phone, as one.
export const asOne = (news: readonly Notice[]): Push => {
	const latest = notOvertaken(news, tagOf).slice(-MOST_TOGETHER);
	const last = latest.at(-1)!;
	const titles = [...new Set(latest.map(({ title }) => title))];
	const tags = new Set(latest.map(tagOf));
	// (Of a week at once, only the headlines, the newest first.)
	const [title, body] =
		latest.length > IN_FULL
			? [titles.at(-1)!, titles.slice(0, -1).toReversed()]
			: [
					titles.join(" · "),
					latest.flatMap(({ body }) => (body ? [body] : [])),
				];
	const push: Push = {
		title: clip(title, latest.length === 1 ? LONGEST_BODY : LONGEST_TITLE),
		body: clip(body.join("\n"), LONGEST_BODY),
		path: last.path,
		...(tags.size === 1 && tagOf(last) ? { tag: tagOf(last) } : {}),
	};
	while (Buffer.byteLength(JSON.stringify(push)) > LONGEST_PUSH) {
		push.title = clip(push.title, LONGEST_TITLE);
		push.body = clip(push.body, Math.floor(push.body.length * 0.8));
	}
	return push;
};

// Which devices each piece of news is for.
export const phonesFor = (
	{ list }: People,
	news: readonly Notice[],
): Map<string, Notice[]> => {
	const byUid = new Map<string, Notice[]>();
	for (const notice of news) {
		const { targetTids, post, by, till, uids } = notice;
		const tids = targetTids ?? (post ? post.teams : undefined) ?? [];
		for (const person of list) {
			if (
				person.id === by ||
				!person.team ||
				!tids.includes(person.team.tid) ||
				(till !== undefined && !isGm(person))
			) {
				continue;
			}
			for (const { uid, phone } of person.devices) {
				if (uid && phone && (!uids || uids.includes(uid))) {
					byUid.set(uid, [...(byUid.get(uid) ?? []), notice]);
				}
			}
		}
	}
	return byUid;
};

const IN_GAME_MS = 5 * MINUTE_MS;

// Sent to all of them at once. What comes back is for those in the middle of a
// game, later (on another of their devices: only what's news of games), and the
// devices that take none any more.
export const sendToPhones = async (
	people: People,
	news: readonly Notice[],
	{
		phones,
		ownerKey,
		site,
		send = sendPush,
	}: {
		phones: (uids: string[]) => Promise<Record<string, Phone>>;
		ownerKey: string;
		site: string;
		send?: typeof sendPush;
	},
) => {
	const now = Date.now();
	const byUid = phonesFor(
		people,
		news.filter(({ till }) => !till || till > now),
	);
	const later: Notice[] = [];
	const gone: string[] = [];
	// (With the other devices of whoever is told of a game: they can be watching
	// it on one that takes no notifications.)
	const devicesOf = new Map<string, string[]>();
	for (const { devices } of people.list) {
		const uids = devices.flatMap(({ uid }) => uid ?? []);
		for (const uid of uids) {
			if (byUid.get(uid)?.some(({ gids }) => gids)) {
				devicesOf.set(uid, uids);
			}
		}
	}
	const known =
		byUid.size > 0
			? await phones([
					...new Set([...byUid.keys(), ...[...devicesOf.values()].flat()]),
				])
			: {};
	let sent = 0;
	await Promise.all(
		[...byUid].map(async ([uid, all]) => {
			const phone = known[uid];
			if (!phone?.push) {
				gone.push(uid);
				return;
			}
			const elsewhere = devicesOf.get(uid)?.some((id) => known[id]?.inGame);
			const { waits = [], its = [] } = Object.groupBy(all, ({ gids }) =>
				phone.inGame || (gids && elsewhere) ? "waits" : "its",
			);
			if (waits.length > 0) {
				later.push(
					...waits.map(({ post: _, targetTids, ...notice }) => ({
						...notice,
						targetTids: targetTids ?? (_ ? (_.teams ?? []) : []),
						notBefore: now + IN_GAME_MS,
						uids: [uid],
						post: false as const,
					})),
				);
			}
			if (its.length === 0) {
				return;
			}
			const tills = its.flatMap(({ till }) => till ?? []);
			const how = await send(asOne(its), phone.push, {
				ownerKey,
				site,
				forMs:
					tills.length === its.length ? Math.min(...tills) - now : STALE_MS,
				urgent: its.some(
					({ till, turn }) => till !== undefined || turn !== undefined,
				),
			});
			if (how === "gone") {
				gone.push(uid);
			} else if (how === "sent") {
				sent += 1;
			}
		}),
	);
	return { later, gone, sent };
};

// ------------------------------------------------------------------- DISCORD

// Everybody reads it: what gives a game away that anybody is still watching
// waits till they're done.
export const splitForDiscord = async (
	people: People,
	news: readonly Notice[],
	phones: (uids: string[]) => Promise<Record<string, Phone>>,
) => {
	const uids = people.list.flatMap(({ devices }) =>
		devices.flatMap(({ uid }) => uid ?? []),
	);
	if (
		uids.length === 0 ||
		!news.some((notice) => notice.gids && channelPost(notice))
	) {
		return { posts: [...news], later: [] };
	}
	const watched = new Set(
		Object.values(await phones(uids)).map(({ gid }) => gid),
	);
	const posts: SyncNotification[] = [];
	const later: Notice[] = [];
	for (const notice of news) {
		if (!notice.gids?.some((gid) => watched.has(gid))) {
			posts.push(notice);
			continue;
		}
		const split = splitPost(notice, (gid) => watched.has(gid));
		if (split.now) {
			posts.push(split.now);
		}
		for (const part of split.later) {
			later.push({ ...part, notBefore: Date.now() + IN_GAME_MS });
		}
	}
	return { posts, later };
};

// The league's Discord, posted to beside whatever else goes on: what a post
// needs of the league is taken from it as it's given.
export class LeagueDiscord {
	private room: DiscordRoom | undefined;
	private teams: ReadonlyMap<number, PostTeam> = new Map();
	private boards: Record<string, Board | undefined> = {};
	private going: Promise<unknown> = Promise.resolve();
	private isDown = false;
	// The link is no webhook's any more.
	isLost = false;

	private keep: (room: DiscordRoom | undefined) => Promise<void>;
	private ask: typeof askDiscord;
	private poster: ReturnType<typeof createDiscordPoster>;

	constructor(
		// Where the room has it: nobody but the server sees that.
		keep: LeagueDiscord["keep"],
		failed: (error: unknown) => void,
		ask = askDiscord,
	) {
		this.keep = keep;
		this.ask = async (...what) => {
			if (this.isDown) {
				throw new DiscordError("Couldn't reach Discord.");
			}
			try {
				return await ask(...what);
			} catch (error) {
				// (Asked no more till the next news: every try is time awake.)
				this.isDown =
					!(error instanceof DiscordError) || (error.status ?? 500) >= 500;
				throw error;
			}
		};
		const setThread = async (place: string, id: string | undefined) => {
			if (this.room) {
				const threads = { ...this.room.threads };
				delete threads[place];
				if (id !== undefined) {
					threads[place] = id;
				}
				this.room = { ...this.room, threads };
				await this.keep(this.room);
			}
		};
		this.poster = createDiscordPoster({
			league: () => 0,
			room: () => this.room,
			teams: async () => this.teams,
			boards: async () => this.boards,
			// (There's only the one of it.)
			claimThread: async (place) => {
				const id = this.room?.threads[place];
				return id === undefined ? "mine" : { id };
			},
			putThread: setThread,
			dropThread: (place) => setThread(place, undefined),
			lost: () => {
				this.isLost = true;
			},
			failed,
			ask: (...what) => this.ask(...what),
		});
	}

	private async look() {
		this.isDown = false;
		this.isLost = false;
		this.teams = new Map(
			(await idb.cache.teams.getAll()).map((t) => [
				t.tid,
				{
					region: t.region,
					name: t.name,
					imgURL: t.imgURL,
					imgURLSmall: t.imgURLSmall,
					colors: t.colors,
					discordId: alertsOf(t.tid).discordId,
				},
			]),
		);
		this.boards = await leagueBoards();
	}

	private then(run: () => Promise<unknown>) {
		this.going = this.going.then(run).catch(() => {});
	}

	// By a link one of its people made there. (Throws what is wrong with it.)
	async connect(link: string, leagueName: string) {
		this.isDown = false;
		const { hook, results } = await tryDiscordLink(link, leagueName, this.ask);
		this.room =
			results === undefined
				? { forum: undefined, channel: hook, threads: {} }
				: { forum: hook, channel: undefined, threads: { [RESULTS]: results } };
		await this.keep(this.room);
		await this.look();
		if (this.room.forum) {
			const tids = (await idb.cache.teams.getAll())
				.filter((t) => !t.disabled && !isSchoolTid(t.tid))
				.map((t) => t.tid);
			this.then(() => this.poster.openForum(tids));
		}
		return { url: `https://discord.com/api/webhooks/${hook.id}/…` };
	}

	async disconnect() {
		this.room = undefined;
		await this.keep(undefined);
	}

	async post(news: readonly SyncNotification[], room: DiscordRoom | undefined) {
		this.room ??= room;
		if (this.room) {
			await this.look();
			this.then(() => this.poster.post(news));
		}
	}

	// Once it's all there.
	done() {
		return this.going;
	}
}

// ------------------------------------------------ WHAT THE LEAGUE WAITS FOR

// What its GMs have been told of that already.
export type StepTold = { began?: string; late?: string; last?: string };

export const longText = (ms: number) => {
	const minutes = Math.round(ms / MINUTE_MS);
	const [n, unit] =
		minutes >= 48 * 60
			? [Math.round(minutes / (24 * 60)), "day"]
			: minutes >= 60
				? [Math.round(minutes / 60), "hour"]
				: [minutes, "minute"];
	return `${n} ${unit}${n === 1 ? "" : "s"}`;
};

// How long before its end whoever hasn't is told so.
const leadOf = (whole: number) => {
	const lead = Math.min(2 * HOUR_MS, whole / 4);
	return lead >= 5 * MINUTE_MS ? lead : undefined;
};

const PAGES: Record<number, string> = {
	[PHASE.PRESEASON]: "roster",
	[PHASE.DRAFT_LOTTERY]: "draft_lottery",
	[PHASE.DRAFT]: "draft",
	[PHASE.FANTASY_DRAFT]: "fantasy_draft",
	[PHASE.RESIGN_PLAYERS]: "negotiation",
	[PHASE.FREE_AGENCY]: "free_agents",
};
const BEGUN: Record<number, string> = {
	[PHASE.PRESEASON]: "The preseason has begun",
	[PHASE.DRAFT]: "The draft has begun",
	[PHASE.FANTASY_DRAFT]: "The fantasy draft has begun",
	[PHASE.RESIGN_PLAYERS]: "Time to re-sign your players",
	[PHASE.FREE_AGENCY]: "Free agency has begun",
};

const namesOf = (tids: readonly number[]) => {
	const names = tids.map(
		(tid) => g.get("teamInfoCache")[tid]?.name ?? "a team",
	);
	const [most, more] =
		names.length > 11 ? [names.slice(0, 10), names.length - 10] : [names, 0];
	return more > 0
		? `${most.join(", ")} and ${more} more`
		: most.length > 1
			? `${most.slice(0, -1).join(", ")} and ${most.at(-1)}`
			: (most[0] ?? "");
};

type Text = { title: string; body: string };

// The lottery or the draft, for when it starts by itself: by its own clock on
// a phone, and by each reader's in Discord.
const startOf = (starts: "lottery" | "draft") =>
	starts === "lottery"
		? { what: "The draft lottery", ends: "" }
		: {
				what:
					g.get("phase") === PHASE.FANTASY_DRAFT
						? "The fantasy draft"
						: "The draft",
				ends: " Your draft board picks for you if you can't make it.",
			};
const momentText = (at: number, timeZone: string) =>
	new Intl.DateTimeFormat("en-US", {
		timeZone,
		weekday: "long",
		month: "long",
		day: "numeric",
		hour: "numeric",
		minute: "2-digit",
		timeZoneName: "short",
	}).format(at);
const START_LEAD_MS = HOUR_MS;

type Waits = {
	key: string;
	// (A stage of many steps begins once.)
	stage: string;
	tids: readonly number[];
	// Said as it begins, to everybody it's for; of a playoff night, by game.
	begins?: Text | "games";
	// How long there is for it as it begins, of its own.
	whole?: string;
	// Said shortly before its end, to whoever hasn't done theirs, and in
	// Discord. (Not at each of many short ones.)
	reminds?: (left: string) => Text & { post: string };
	// "The league is waiting for you to ..."
	todo: string;
	path: string;
	// Those who have done theirs.
	ready: () => Promise<readonly number[]>;
};

const whatWaits = async (
	readyUps: () => Promise<Record<string, DraftReadyEntry | null>>,
	timed: boolean,
): Promise<Waits | undefined> => {
	const phase = g.get("phase");
	const step = await stepInFront();
	if (step) {
		const { key, stageKey: stage, onClockTid, waitingTo, starts } = step;
		if (phase === PHASE.AFTER_DRAFT || step.held) {
			return;
		}
		const path = PAGES[phase] ?? "trade";
		if (onClockTid !== undefined) {
			const todo = "make your pick";
			const times = timed ? g.get("draftPickTime") : [];
			const time = times.every((time) => time === times[0]) ? times[0] : null;
			const inTheEnd = {
				board: "Your draft board picks for you after that.",
				cpu: "The game picks for you after that.",
				skip: "Your pick is skipped after that, and you can make it later.",
			}[g.get("draftTimeOut")];
			return {
				key,
				stage,
				tids: waitedForTids().filter((tid) => tid === onClockTid),
				begins: {
					title: BEGUN[phase]!,
					body: "You'll be told when you're on the clock.",
				},
				whole: time ? ` Each pick has ${longText(time * MINUTE_MS)}.` : "",
				reminds: (left) => ({
					title: `${left} left to ${todo}`,
					body: inTheEnd,
					post: `${left} left to make the pick`,
				}),
				todo,
				path,
				ready: async () => [],
			};
		}
		const isOneOfMany =
			phase === PHASE.FREE_AGENCY && g.get("daysLeft") < FREE_AGENCY_DAYS;
		return {
			key,
			stage: starts ? `${stage}:${starts}` : stage,
			tids: waitedForTids(),
			...(isOneOfMany
				? {}
				: {
						begins: {
							title: starts
								? `${startOf(starts).what} is next`
								: (BEGUN[phase] ?? "The league is waiting"),
							body: `Ready up to ${waitingTo}.`,
						},
						reminds: (left) => ({
							title: `${left} left`,
							body:
								phase === PHASE.RESIGN_PLAYERS
									? "Re-sign your players and ready up. The game decides for you after that."
									: `Ready up to ${waitingTo}. The league goes on without you after that.`,
							post: `${left} left to ready up to ${waitingTo}`,
						}),
					}),
			todo: waitingTo,
			path,
			ready: async () =>
				readyTeamTids(await readyUps(), waitedForTids(), stage, step.step),
		};
	}
	const night = phase === PHASE.PLAYOFFS ? await getClockDay() : undefined;
	return (
		night?.waits && {
			key: `night:${night.key}`,
			stage: `night:${night.key}`,
			tids: night.waits.tids,
			begins: "games",
			reminds: (left) => ({
				title: `${left} left to play your game`,
				body: "It's simmed after that.",
				post: `${left} left to play tonight's games`,
			}),
			todo: "play your game",
			path: "daily_schedule",
			ready: async () => [],
		}
	);
};

// Each GM's own game of a playoff night.
const newsOfGames = async (tids: readonly number[], whole: string) => {
	const teams = g.get("teamInfoCache");
	return (await getSchedule(true)).flatMap(({ homeTid, awayTid }) => {
		const theirs = [awayTid, homeTid].filter((tid) => tids.includes(tid));
		const title = `${teams[awayTid]?.abbrev} @ ${teams[homeTid]?.abbrev}`;
		return theirs.length === 0
			? []
			: {
					title,
					body: `The league is waiting for your game.${whole}`,
					targetTids: theirs,
					post: {
						title,
						body: "The league is waiting for this game.",
						asks: theirs,
					},
				};
	});
};

// The lottery or the draft that nobody readies up for: when it is, and again
// shortly before.
const newsOfStart = async (
	told: StepTold,
	{ autoPlay, shown }: Partial<Pick<Look, "autoPlay" | "shown">>,
): Promise<{ told: StepTold; news: Notice[]; next?: number } | undefined> => {
	const step = await stepInFront();
	const by = draftStartsBy();
	if (!step?.starts || by === "ready") {
		return;
	}
	const at = shown?.step?.key === step.key ? shown.step.till : undefined;
	if (by === "time" && at === undefined) {
		return { told, news: [] };
	}
	const now = Date.now();
	const { what, ends } = startOf(step.starts);
	// (Told again when it's moved.)
	const key = `${step.key}:${at ?? by}`;
	const say = (title: string, body: string, post: string): Notice => ({
		title,
		body,
		targetTids: waitedForTids(),
		path: PAGES[g.get("phase")]!,
		tag: `step:${step.key}`,
		till: at ?? null,
		post: { title, body: post },
	});
	if (told.began !== key) {
		const zone = parseDraftTime(
			g.get("draftStartTime"),
			autoPlay?.timeZone ?? "UTC",
		)?.timeZone;
		return {
			told: { ...told, began: key },
			news: [
				at === undefined
					? say(
							`${what} is next`,
							"It starts when a commissioner or mod starts it.",
							"It starts when a commissioner or mod starts it.",
						)
					: say(
							`${what} is next`,
							`It starts ${momentText(at, zone ?? "UTC")}.${ends}`,
							`It starts <t:${Math.round(at / 1000)}:F>.`,
						),
			],
		};
	}
	// (Not when that was told only just before.)
	const since = autoPlay?.step?.since ?? now;
	if (
		at === undefined ||
		told.late === key ||
		at - since < 2 * START_LEAD_MS ||
		at <= now
	) {
		return { told, news: [] };
	}
	const next = at - START_LEAD_MS;
	return now < next
		? { told, news: [], next }
		: {
				told: { ...told, late: key },
				news: [
					say(
						`${what} starts in ${longText(at - now)}`,
						ends.trim(),
						`It starts <t:${Math.round(at / 1000)}:R>.`,
					),
				],
			};
};

// Whether there's news in what the league waits for just now, and when there
// may be next.
export const newsOfStep = async (
	told: StepTold = {},
	{ autoPlay, shown }: Partial<Pick<Look, "autoPlay" | "shown">>,
	readyUps: () => Promise<Record<string, DraftReadyEntry | null>>,
): Promise<{ told: StepTold; news: Notice[]; next?: number }> => {
	const starting = await newsOfStart(told, { autoPlay, shown });
	if (starting) {
		return starting;
	}
	const waits = await whatWaits(readyUps, shown?.enabled === true);
	if (!waits) {
		return { told, news: [] };
	}
	const now = Date.now();
	const { key, stage, tids, begins, reminds, todo, path } = waits;
	const till =
		shown?.step?.key === key && shown.step.till > now
			? shown.step.till
			: undefined;
	const after = { ...told };
	const say = (...news: SyncNotification[]) => ({
		told: after,
		news: news.map((one) => ({
			...one,
			path,
			tag: `step:${stage}`,
			till: till ?? null,
		})),
	});

	if (begins && told.began !== stage) {
		after.began = stage;
		const whole =
			waits.whole ??
			(till === undefined ? "" : ` You have ${longText(till - now)}.`);
		if (begins === "games") {
			return say(...(await newsOfGames(tids, whole)));
		}
		return say({
			title: begins.title,
			body: `${begins.body}${whole}`,
			targetTids: waitedForTids(),
			// (Its own news says so there: "Advanced to ...")
			post:
				BEGUN[g.get("phase")] && g.get("phase") !== PHASE.FANTASY_DRAFT
					? false
					: {
							title: begins.title,
							body: `Everybody has to ready up to ${todo}.`,
						},
		});
	}

	const missing = async () => {
		const ready = await waits.ready();
		return tids.filter((tid) => !ready.includes(tid));
	};
	const { since } = autoPlay?.step ?? {};
	const lead =
		till === undefined || since === undefined
			? undefined
			: leadOf(till - since);
	let next: number | undefined;
	if (reminds && tids.length > 0 && lead !== undefined && told.late !== key) {
		if (now >= till! - lead) {
			after.late = key;
			const late = await missing();
			const { title, body, post } = reminds(longText(till! - now));
			return say(
				...(late.length > 0
					? [
							{
								title,
								body,
								targetTids: late,
								post: {
									title: post,
									body: `Waiting for the ${namesOf(late)}.`,
									asks: late,
								},
							},
						]
					: []),
			);
		}
		next = till! - lead;
	}
	if (tids.length > 1 && told.last !== key) {
		const [last, ...more] = await missing();
		if (last !== undefined && more.length === 0) {
			after.last = key;
			return say({
				title: "Everyone's ready but you",
				body: `The league is waiting for you to ${todo}.`,
				targetTids: [last],
				post: {
					title: `The league is waiting for the ${namesOf([last])}`,
					body: `Everyone else is ready to ${todo}.`,
					color: last,
					asks: [last],
				},
			});
		}
	}
	return { told, news: [], next };
};

// A GM the league has stopped waiting for is told so.
export const newsOfAway = (tids: readonly number[]): Notice[] =>
	tids.map((tid) => ({
		title: "You're Away now",
		body: "The league doesn't wait for you, and the game decides for your team, until you do something in it again.",
		targetTids: [tid],
		till: null,
		path: "multiplayer",
		post: false,
	}));
