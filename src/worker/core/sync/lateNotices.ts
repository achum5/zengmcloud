// PHONE MESSAGES THAT WAIT FOR A GAME TO BE OVER.
//
// A message says which games it's news of (SyncNotification.gids), and none
// goes out while one of them is still being played live: the rule the pages go
// by (util/liveGameGate.ts). All of them come through here on their way out
// (`tell`), whatever they are.
//
// - Live by the league's clock: it carries when that's over (notBefore).
// - Live on a league mate's screen, or this one's: till it's over there. The
//   league's Discord gets what else there is in it meanwhile (gameRows.ts).
// - And a GM with a device still in a live game, whose other ones would tell
//   them how it ended: theirs waits for that, and nobody else's. (That device's
//   own are held for it where they're sent from: liveHoldLease.ts.) Discord,
//   which everybody reads, waits for whoever is still in that very game.
//
// One that waits does so in the room, so that it goes out whatever becomes of
// the device that wrote it. That device sends it when the time comes; any other
// in the room does a minute later if it's still there. Each has an id only one
// push can be made under, so the league gets it once.

import { roomNow } from "../../../common/roomClock.ts";
import { syncDebugLog } from "./debugLog.ts";
import { channelPost } from "./discord.ts";
import { splitPost } from "./gameRows.ts";
import type { SyncNotification } from "./notifications.ts";

export type LateNotice = SyncNotification & {
	id: string;
	// (Where it's a screen it waits for, only as far as a build that knows of
	// no gids goes by it.)
	notBefore: number;
	// Then it's this, and its games being over.
	from?: number;
	authorId: string;
};

export type LateNoticeTransport = {
	clientId: string;
	// The room's one list of them.
	parkNotice?(notice: LateNotice): Promise<void>;
	fetchNotices?(): Promise<LateNotice[]>;
	dropNotices?(ids: string[]): Promise<void>;
};

const OTHERS_AFTER_MS = 60_000;
// (So that a room full of devices doesn't all ask at once.)
const OTHERS_SPREAD_MS = 30_000;
const RETRY_MS = 30_000;
// Looked at again this often at the least: the clock may be set meanwhile.
const LONGEST_WAIT_MS = 5 * 60_000;
// Nobody was here to send it: it's no news any more.
const STALE_MS = 12 * 60 * 60_000;
// Longer than any game is played on a screen.
const LONGEST_GAME_MS = 6 * 60 * 60_000;
// How often a GM still in a live game is looked at again.
const STILL_PLAYING_MS = 60_000;

export const createLateNotices = ({
	transport,
	send: sendIt,
	isLive = () => false,
	playing = async () => ({ busy: new Set(), all: [] }),
	now = roomNow,
	random = Math.random,
}: {
	transport: () => LateNoticeTransport;
	// False: already sent, by another device.
	send: (notice: SyncNotification) => Promise<boolean | undefined>;
	// Whether any of these games is being played live on somebody's screen, as
	// far as is known here.
	isLive?: (gids: readonly number[]) => boolean;
	// The teams there are phones for, and those with a device in the middle of a
	// live game that's not the one to be told. And the games any other device is
	// still in.
	playing?: () => Promise<{
		busy: ReadonlySet<number>;
		all: number[];
		watched?: ReadonlySet<number>;
	}>;
	now?: () => number;
	random?: () => number;
}) => {
	const send = ({ rows: _, ...notice }: SyncNotification) => sendIt(notice);
	const waiting = new Map<string, LateNotice>();
	const spread = OTHERS_AFTER_MS + random() * OTHERS_SPREAD_MS;
	let timer: ReturnType<typeof setTimeout> | undefined;
	let lookAt = Infinity;
	let retryAt = -Infinity;
	let running = false;
	let stopped = false;

	// Those seen here to wait for a screen, and when they no longer had to.
	const freeAt = new Map<string, number>();

	const dueAt = (notice: LateNotice) => {
		if (notice.gids && isLive(notice.gids)) {
			freeAt.set(notice.id, Infinity);
			return Infinity;
		}
		if (freeAt.get(notice.id) === Infinity) {
			freeAt.set(notice.id, now());
		}
		return Math.max(
			retryAt,
			Math.max(
				notice.from ?? notice.notBefore,
				freeAt.get(notice.id) ?? -Infinity,
			) + (notice.authorId === transport().clientId ? 0 : spread),
		);
	};

	const arm = () => {
		clearTimeout(timer);
		const next = Math.min(lookAt, ...[...waiting.values()].map(dueAt));
		if (stopped || next === Infinity) {
			return;
		}
		timer = setTimeout(
			run,
			Math.min(LONGEST_WAIT_MS, Math.max(0, next - now())),
		);
		(timer as { unref?: () => void }).unref?.();
	};

	const forget = (id: string) => {
		waiting.delete(id);
		freeAt.delete(id);
	};

	const park = async (notice: LateNotice) => {
		waiting.set(notice.id, notice);
		arm();
		try {
			await transport().parkNotice?.(notice);
		} catch (error) {
			// (This device still has it.)
			syncDebugLog("notice:park-failed", { error: String(error) });
		}
	};

	const hold = (notice: SyncNotification & { notBefore: number }) =>
		park({
			...notice,
			...(notice.gids && isLive(notice.gids)
				? { from: notice.notBefore, notBefore: now() + LONGEST_GAME_MS }
				: {}),
			id: notice.onceId ?? `late-${crypto.randomUUID()}`,
			authorId: transport().clientId,
		});

	// Sent, but to those it would give the game they're in away to: theirs is
	// kept. Undefined: that's all of them.
	const deliver = async (whole: SyncNotification) => {
		if (!whole.gids) {
			return { sent: await send(whole) };
		}
		const { targetTids } = whole;
		const { busy, all, watched } = await playing();
		const waits = [...busy].filter((tid) => targetTids?.includes(tid) ?? true);
		const onceId = whole.onceId ?? `late-${crypto.randomUUID()}`;
		const { now: post, later } = splitPost(
			{ ...whole, onceId },
			(gid) => watched?.has(gid) === true,
		);
		if (
			!post &&
			later.length + waits.length > 0 &&
			(targetTids ?? all).every((tid) => busy.has(tid))
		) {
			return undefined;
		}
		for (const part of later) {
			await hold({ ...part, notBefore: now() + STILL_PLAYING_MS });
		}
		const notice =
			later.length > 0
				? { ...whole, post: post?.post ?? false, onceId }
				: whole;
		if (waits.length === 0) {
			return { sent: await send(notice) };
		}
		for (const tid of waits) {
			await hold({
				...notice,
				targetTids: [tid],
				post: false,
				onceId: `${onceId}-gm${tid}`,
				notBefore: now() + STILL_PLAYING_MS,
			});
		}
		return {
			sent: await send({
				...notice,
				post: channelPost(notice) ?? false,
				targetTids: (targetTids ?? all).filter((tid) => !busy.has(tid)),
				onceId,
			}),
		};
	};

	const run = async () => {
		if (running || stopped) {
			return;
		}
		running = true;
		const done: string[] = [];
		try {
			if (now() >= lookAt) {
				lookAt = Infinity;
				for (const notice of (await transport().fetchNotices?.()) ?? []) {
					waiting.set(notice.id, notice);
				}
			}
			for (const notice of waiting.values()) {
				if (stopped || dueAt(notice) > now()) {
					continue;
				}
				const { id, authorId, notBefore, from, ...message } = notice;
				// (From when it was seen here to be over: a game can be left paused
				// for a day.)
				if (now() - Math.max(notBefore, freeAt.get(id) ?? 0) < STALE_MS) {
					const out = await deliver({ ...message, onceId: id });
					if (!out) {
						await park({
							...message,
							id,
							authorId,
							notBefore: now() + STILL_PLAYING_MS,
						});
						continue;
					}
					syncDebugLog("notice:late-sent", {
						id,
						first: out.sent !== false,
					});
				}
				done.push(id);
				forget(id);
			}
		} catch (error) {
			retryAt = now() + RETRY_MS;
			syncDebugLog("notice:late-failed", { error: String(error) });
		}
		try {
			if (done.length > 0) {
				await transport().dropNotices?.(done);
			}
		} catch {
			// (Sent once whoever finds it there.)
		} finally {
			running = false;
			arm();
		}
	};

	return {
		// Out it goes, now or when it gives nothing away any more. False: it was
		// sent already, by another device.
		tell: async (notice: SyncNotification): Promise<boolean | undefined> => {
			const { notBefore = 0, ...message } = notice;
			if (notice.gids && isLive(notice.gids)) {
				const { now: rest, later } = splitPost(message, (gid) => isLive([gid]));
				if (!rest) {
					await hold({ ...notice, notBefore });
					return undefined;
				}
				if (notice.targetTids?.length !== 0) {
					await hold({ ...message, rows: undefined, post: false, notBefore });
				}
				for (const part of later) {
					await hold({ ...part, notBefore });
				}
				if (notBefore > now()) {
					await hold({ ...rest, notBefore });
				} else if (!(await deliver(rest))) {
					await hold({ ...rest, notBefore: now() + STILL_PLAYING_MS });
				}
				return undefined;
			}
			if (notBefore > now()) {
				await hold({ ...notice, notBefore });
				return undefined;
			}
			const out = await deliver(message);
			if (!out) {
				await hold({ ...notice, notBefore: now() + STILL_PLAYING_MS });
			}
			return out?.sent;
		},
		// Games are over, or known of, that weren't.
		recheck: arm,
		// What's waiting in the room, looked at: on connecting, and (`after`) a
		// while after a game that was on past the end of its day is over.
		look: (after = false) => {
			lookAt = Math.min(lookAt, after ? now() + spread : now());
			arm();
		},
		stop: () => {
			stopped = true;
			clearTimeout(timer);
		},
	};
};
