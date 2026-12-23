// A CLOSE ONE, WHILE THERE'S STILL TIME TO WATCH IT.
//
// Under auto play's real clock a game is live on every device for as long as
// a game takes (common/clockGame.ts), and league mates aren't looking at the
// game all night. One of theirs that's close late in the fourth, or goes to
// overtime, is told on their phone, in time to open it: with two minutes
// left, or earlier where the league's clock runs fast, so that there's a
// minute of theirs before it's over.
//
// Any device in the room that's open sends it as that moment comes; the id is
// the same on each, so the room gets it once. One that comes in later than
// that says nothing: it's old news. All from the game's row (its scoring, and
// who scored), and nothing past the moment it speaks of.

import { clockGameWhen, type ClockGame } from "../../../common/clockGame.ts";
import { formatClock } from "../../../common/formatClock.ts";
import { roomNow } from "../../../common/roomClock.ts";
import type { Game } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { liveClockGames } from "../../util/clockGames.ts";
import { decodeScorer } from "../../util/gameTimeline.ts";
import { g } from "../../util/index.ts";
import { untimedFrom } from "./clockLive.ts";
import { placeToPlay, teamPlace } from "./newsNotices.ts";
import type { SyncNotification } from "./notifications.ts";

// Two minutes and ten seconds on the game's clock, or this long on theirs.
const LEFT_SECONDS = 130;
const TO_WATCH_MS = 60_000;
// Less than this and it's over before the app is open.
const LEAST_TO_WATCH_MS = 35_000;
const CLOSE_POINTS = 4;
// How late a device can be to say it.
const LATE_MS = 15_000;

export type CloseFinish = {
	at: number;
	// Seconds left in the fourth; undefined: overtime is about to start.
	left: number | undefined;
	// Seconds of game played.
	played: number;
	// Home then away.
	pts: [number, number];
};

const scoreAt = (scoring: readonly number[], played: number) => {
	const pts: [number, number] = [0, 0];
	for (let i = 0; i + 2 < scoring.length && scoring[i]! <= played; i += 3) {
		pts[scoring[i + 1] === 1 ? 1 : 0] += scoring[i + 2]!;
	}
	return pts;
};

// When a game is worth telling of, if it ever is.
export const closeFinish = (
	game: ClockGame,
	noClockFrom = Infinity,
): CloseFinish | undefined => {
	const last = game.numPeriods - 1;
	const fourth = game.periods[last];
	if (!fourth || game.scoring.length === 0 || fourth.to <= fourth.from) {
		return;
	}
	const msPerSecond =
		(fourth.endsAt - fourth.startsAt) / (fourth.to - fourth.from);
	const left = Math.min(
		fourth.to - fourth.from,
		Math.max(LEFT_SECONDS, Math.ceil(TO_WATCH_MS / msPerSecond)),
	);
	const played = fourth.to - left;
	const pts = scoreAt(game.scoring, played);
	if (
		left * msPerSecond >= LEAST_TO_WATCH_MS &&
		played < noClockFrom &&
		Math.abs(pts[0] - pts[1]) <= CLOSE_POINTS
	) {
		return {
			at: clockGameWhen(game, { period: last, at: played }),
			left,
			played,
			pts,
		};
	}
	const overtime = game.periods[last + 1];
	// (From the end of the fourth, over the break.)
	if (overtime && overtime.endsAt - fourth.endsAt >= LEAST_TO_WATCH_MS) {
		return {
			at: fourth.endsAt,
			left: undefined,
			played: fourth.to,
			pts: scoreAt(game.scoring, fourth.to),
		};
	}
};

type Row = Pick<Game, "gid" | "teams" | "scorers" | "neutralSite">;

export const closeFinishText = (
	{ left, played, pts }: CloseFinish,
	scoring: readonly number[],
	row: Row,
	tid: number,
	teams: Parameters<typeof teamPlace>[0],
	lastName: (pid: number) => string | undefined,
) => {
	const side = row.teams[0]!.tid === tid ? 0 : 1;
	const other = side === 0 ? 1 : 0;
	const by = pts[side] - pts[other];
	const name = (i: 0 | 1) =>
		teams.find((t) => t.tid === row.teams[i]!.tid)?.name ?? "";

	const opponent = row.teams[other]!.tid;
	const where =
		side === 1 && !row.neutralSite
			? placeToPlay(teams, opponent)
			: `against ${teamPlace(teams, opponent).text}`;
	const title =
		left === undefined
			? `Overtime ${where}`
			: `${by === 0 ? "Tied" : `${by > 0 ? "Up" : "Down"} ${Math.abs(by)}`} ${where}, ${formatClock(left)} left`;

	// Their own man with the most so far.
	const points = new Map<number, number>();
	for (let i = 0; i + 2 < scoring.length && scoring[i]! <= played; i += 3) {
		const { pid } = decodeScorer(row.scorers?.[i / 3]);
		if (pid !== undefined && scoring[i + 1] === side) {
			points.set(pid, (points.get(pid) ?? 0) + scoring[i + 2]!);
		}
	}
	const [top] = [...points].sort((a, b) => b[1] - a[1]);
	const topName = top && lastName(top[0]);
	const [ahead, behind] = by >= 0 ? [side, other] : [other, side];
	return {
		title,
		body: [
			`${name(ahead as 0 | 1)} ${pts[ahead]}, ${name(behind as 0 | 1)} ${pts[behind]}.`,
			...(top && topName ? [`${topName} has ${top[1]}.`] : []),
			"Tap to watch the finish.",
		].join(" "),
	};
};

type Room = {
	readHoldingTids(): Promise<ReadonlySet<number>>;
	publishNotification(
		notification: SyncNotification,
	): Promise<boolean | undefined>;
};

export const createCloseFinishes = ({
	room,
	log,
	now = roomNow,
}: {
	room: () => Room | undefined;
	log: (event: string, data: Record<string, unknown>) => void;
	now?: () => number;
}) => {
	// Each live game's moment, worked out once: undefined, it has none (or
	// it's been told).
	let moments = new Map<string, CloseFinish | undefined>();

	const tell = async (gid: number, tipAt: number, close: CloseFinish) => {
		const to = room();
		const row = await idb.cache.games.get(gid);
		if (!to || !row?.scoring) {
			return;
		}
		// (A device in the middle of a live game gets its messages after it: too
		// late for this one.)
		const holding = await to.readHoldingTids();
		const teams = await idb.cache.teams.getAll();
		for (const { tid } of row.teams) {
			if (!g.get("userTids").includes(tid) || holding.has(tid)) {
				continue;
			}
			const names = new Map<number, string>();
			for (const { pid } of row.teams.find((t) => t.tid === tid)?.players ??
				[]) {
				const p = await idb.cache.players.get(pid);
				if (p) {
					names.set(pid, p.lastName);
				}
			}
			const first = await to.publishNotification({
				...closeFinishText(close, row.scoring, row, tid, teams, (pid) =>
					names.get(pid),
				),
				targetTids: [tid],
				path: "daily_schedule/live",
				onceId: `close-${gid}-${tipAt}-${tid}`,
			});
			log("closeFinish:told", { gid, tid, first });
		}
	};

	return {
		tick: () => {
			if (!room()) {
				return;
			}
			const at = now();
			const userTids = g.get("userTids");
			const live = new Map<string, CloseFinish | undefined>();
			for (const game of liveClockGames(at)) {
				if (!game.tids.some((tid) => tid >= 0 && userTids.includes(tid))) {
					continue;
				}
				const key = `${game.gid}:${game.tipAt}`;
				let close = moments.has(key)
					? moments.get(key)
					: closeFinish(game, untimedFrom(game));
				if (close && at >= close.at) {
					if (at < close.at + LATE_MS) {
						void tell(game.gid, game.tipAt, close).catch((error) => {
							log("closeFinish:failed", {
								gid: game.gid,
								error: String(error),
							});
						});
					}
					close = undefined;
				}
				live.set(key, close);
			}
			moments = live;
		},
	};
};
